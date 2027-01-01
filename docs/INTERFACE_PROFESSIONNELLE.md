# AeroGuard Morocco · Professional Edition

**Aviation Intelligence & Anomaly Analytics** est un prototype analytique ENSIAS. Il ne s’agit pas d’un dispositif certifié de contrôle aérien.

## Parcours de démonstration

1. **Vue d’ensemble** affiche les avions, événements, alertes et prédictions de la fenêtre choisie. Les indicateurs météo portent sur les dernières positions par avion. Une panne MongoDB, une collection vide et un flux retardé produisent des états différents.
2. **Radar aérien** affiche au plus 1 200 positions valides. La zone pilote couvre 32 à 36° N et 9 à 5° O. Ouvrir « Filtres » au-dessus de la carte. Les plages complètes conservent les valeurs manquantes. Cliquer sur un avion ou sélectionner un résultat de recherche. « Centrer » centre la carte sur la sélection et « Maroc » rétablit la vue initiale. Les KPI avion et météo suivent les filtres. Les compteurs des alertes et prévisions portent sur toute la fenêtre. La carte affiche un avertissement si le chargement des tuiles échoue.
3. **Anomalies** filtre les 500 dernières alertes de la fenêtre ou de la date UTC explicitement choisie. Les règles portent sur les mesures enregistrées. L’explication utilise les seuils du code actuel. Le seuil statistique manque sur certains anciens enregistrements. Les alertes sont exportables en CSV et ne prouvent aucun incident réel.
4. **Prédictions** distingue la mesure initiale de la prévision à horizon et de la mesure future. Seule une observation du même appareil, du même mode et de la même source, à la seconde cible exacte permet de calculer une erreur. À 120 secondes entre acquisitions, certaines prévisions à 60 secondes restent sans comparaison. Les deux variantes RF et le seuil Isolation Forest sont des champs additionnels. Les anciennes observations ne sont pas réécrites. Le tableau est limité aux 200 dernières prévisions. Les variables absentes sont listées sur les nouveaux événements scorés, y compris les variables météo qui peuvent empêcher B mais laisser A disponible.
5. **Historique** exploite les colonnes nécessaires de ml_features. Le nombre d’avions distincts se calcule sur la période et la couverture sur toutes ses positions. Deux dates sont comparées sur l’intersection des cellules et heures effectivement couvertes. Les exports journaliers, horaires, par cellule et comparatifs sont téléchargeables. Le trafic observé sur 119 dates ne permet pas de déduire le trafic exhaustif du Maroc.
6. **Supervision** distingue les sondes HTTP et MongoDB des dernières données reçues. Un topic présent peut être vide. Les producteurs sont observés indirectement par leurs messages, sans accès au socket Docker. L’horodatage météo est celui de la collecte. Le contrôle Kafka utilise au plus 500 messages par partition, comprenant éventuellement des doublons de relance. Les compteurs de Kafka et de MongoDB ne mesurent donc pas la même chose. Une mesure Kafka de plus de dix minutes est présentée comme inconnue. Le manifeste et les fichiers Gold renseignent le dernier contrôle Iceberg, sans exécuter de requête Spark depuis Streamlit.
Les anciens favoris `/about` redirigent vers la vue d’ensemble.

## Modes et performance

LIVE accepte opensky et adsb.lol, mode live et un âge de 0 à LIVE_MAX_AGE_S inclus, 600 secondes par défaut. La vérification E2E exige une corrélation de moins de 600 secondes. Les fragments du flux se rafraîchissent toutes les 10 secondes. L’acquisition prévue est de 120 secondes et dépend de la disponibilité de l’API. REPLAY conserve les temps historiques. DEMO utilise une base isolée, un bandeau et des exemples fictifs. Aucune panne ne déclenche de substitution par des données synthétiques.

La base du thème se trouve dans `.streamlit/config.toml`. Les styles du dashboard sont dans `dashboard/components/style.css`. La préférence clair/sombre est conservée dans le navigateur pendant un an, sans identifiant utilisateur. dashboard/app.py orchestre les six pages de dashboard/views. Les accès en lecture sont dans dashboard/services et les composants dans dashboard/components. Les requêtes ont des projections, des limites et des délais. La connexion est partagée par configuration. Le cache Gold utilise les noms, tailles et dates de modification des fichiers. Les sondes HTTP sont conservées 25 secondes. La supervision se rafraîchit toutes les 30 secondes.

## Contrats techniques

Les entrées invalides sont rejetées avant le partitionnement Flink. Le producteur vérifie les erreurs de livraison en plus de la vidange de file. Les champs altitude_variant, velocity_variant, missing_features et anomaly_threshold sont facultatifs pour la lecture des anciens événements. model_variant garde le sens de variante Isolation Forest. La clé d’historique MongoDB reste mode et event_id. Le nouvel index mode, icao24, event_ts accélère les trajectoires et le rapprochement temporel.

Le volume flink_checkpoints partage /opt/flink/checkpoints entre JobManager et TaskManager. L’intervalle est de 60 secondes, avec quatre tentatives de reprise à dix secondes. La rétention des checkpoints ne remplace pas la haute disponibilité du JobManager. Pour restaurer explicitement un état compatible, vérifier au préalable le dernier chemin COMPLETED et l’absence de job actif. Dans le conteneur JobManager, utiliser flink run -d -s file:///opt/flink/checkpoints/ID/chk-N -py /opt/flink/usrlib/streaming/flink_job.py. Remplacer ID et N par les valeurs réellement observées. Sans restauration, une nouvelle soumission lit les offsets disponibles depuis le début. Les upserts MongoDB sont idempotents, le topic scoré peut contenir des répétitions.

## Données du radar et des analyses

| Élément | Lecture et interprétation |
| --- | --- |
| Identité | `mode` sépare les sessions Direct, Rejeu et Démo. La clé de sélection combine `source` et `icao24`. La recherche utilise aussi `callsign`. Le producteur de `positions_current` conserve un seul document par mode et ICAO24. Les sources déjà écrasées ne peuvent y être distinguées. |
| Carte | `latitude`, `longitude` en degrés dans l’ordre Leaflet. `heading_deg` provient de la route sol. Un disque remplace l’avion si la direction manque. Le symbole rouge suit `alert_flag`. Le nombre affiché correspond aux marqueurs après filtres, y compris ceux hors du cadrage choisi. |
| Mesures | `event_ts` en secondes Unix UTC. `altitude_m` divisée par 0,3048 donne les ft. `velocity_mps` multipliée par 3 600/1 852 donne les kt. `vertical_rate_mps` multiplié par 60/0,3048 donne les ft/min. Les filtres conservent les unités SI. |
| Profil et trajectoire | Les 100 dernières observations au maximum de `positions_history` pour la sélection, jusqu’à la mesure affichée, sont triées par temps croissant. Une interruption de plus de 300 s pour adsb.lol ou 180 s pour les autres sources sépare les segments. |
| Météo | `weather_surface_match` autorise les mesures `temperature_2m` et `wind_speed_10m`. `weather_upper_match` autorise `temperature_250hPa` et `wind_speed_250hPa`. Températures en °C et vent en m/s. Ces valeurs associées par maille ne constituent pas des relevés embarqués. |
| Signalements et prévisions | La fiche exploite les champs du même événement que la position, dont `rules_triggered`, `alert_type`, `anomaly_score`, `model_status`, `predicted_altitude_m`, `predicted_velocity_mps` et `prediction_horizon_s`. Le score est brut. Les compteurs lisent `alerts` et `predictions`. L’échéance prévue peut dépasser le curseur, mais aucune mesure future n’est utilisée. |
| Gold | Les 300 000 premières positions au maximum sont chargées avec projection de colonnes et avertissement si la lecture est partielle. La matrice compte les ICAO24 distincts par jour de semaine et heure UTC. Le nuage utilise au plus 5 000 points et le statut `on_ground`. La densité compte les positions par cellule de 0,1° arrondie, limitée aux 2 000 cellules les plus observées. |

En Rejeu, le radar démarre à la fin de l’historique avec l’instantané courant et les totaux cumulés. Pendant la lecture, il reconstruit la dernière position par source et appareil sur les 6 000 événements les plus récents des dernières `LIVE_MAX_AGE_S` secondes. Le curseur borne également les événements de la vue d’ensemble, des anomalies et des prédictions. L’historique Gold est également borné par le curseur à la seconde, avec l’intégralité de la période de nouveau disponible en Direct. Les rapports hors ligne et la supervision conservent leurs périodes propres.

Streamlit 1.53.1 accepte la sélection PyDeck par couche. Le composant Leaflet 1.9.4 local permet en plus de gérer les erreurs de tuiles, la caméra par onglet et les symboles composites. Le navigateur charge uniquement le fond géographique depuis OpenStreetMap. Le script, le style Leaflet et sa licence BSD sont livrés dans le dashboard. Le fournisseur de tuiles voit les zones consultées. L’image avion.png fournie est générique. Le radar ne déduit ni immatriculation, ni modèle, ni itinéraire. Les jauges correspondent aux associations météo positives parmi les observations de la fiche. La barre de rejeu avance à ×1, ×2 ou ×4. Les boutons de pas recherchent la date observée strictement précédente ou suivante.

## Validation locale initiale (V1)

Depuis la racine du dépôt, l’environnement temporaire évite de modifier celui des pipelines. Docker Desktop fournit MongoDB sur un port local isolé. Le test lit les 100 premières observations de l’historique normalisé et les données météo locales.

```sh
python3.11 -m venv /tmp/agui
/tmp/agui/bin/pip install -r requirements-dashboard.txt mongomock pytest playwright
/tmp/agui/bin/pip install confluent-kafka==2.11.1
(set -e
mongo=$(docker run --rm -d --memory=768m -p 127.0.0.1:27183:27017 mongo:7.0)
trap 'docker stop "$mongo" >/dev/null' EXIT
env RUN_MONGO_IT=1 MONGO_URI=mongodb://127.0.0.1:27183 /tmp/agui/bin/python -m pytest -q tests/test_dashboard_radar.py tests/test_ui_professional.py tests/test_professional.py tests/test_live.py tests/test_mongo_dashboard_it.py > /tmp/agmongo.log 2>&1)
cat /tmp/agmongo.log
docker compose build dashboard
(set -e
ui=$(docker run -d --rm --network none --memory 768m -v "$PWD/data/gold_exports/ml_features:/opt/aeroguard/data/gold_exports/ml_features:ro" aeroguard-dashboard:local)
trap 'docker stop "$ui" >/dev/null' EXIT
sleep 4
docker exec "$ui" python -c 'import urllib.request; print(urllib.request.urlopen("http://127.0.0.1:8501/_stcore/health").read())'
docker exec "$ui" python -c 'from streamlit.testing.v1 import AppTest; a=AppTest.from_file("dashboard/app.py",default_timeout=40).run(); a.switch_page("views/historical.py").run(); assert not a.exception; print(len(a.get("plotly_chart")),a.metric[0].value)'
docker stats --no-stream --format '{{.MemUsage}}' "$ui")
```

Résultats sur le Mac de développement au 31 décembre 2026 — 16 tests réussis, image construite et réponse de santé `ok`. Le conteneur isolé du réseau signale normalement l’absence de MongoDB, puis affiche les 109 892 observations Gold et cinq graphiques Plotly sous une limite de 768 Mio. Cette vérification ne mesure pas la consommation de la plateforme complète.

Le contrôle visuel ponctuel a utilisé Chrome avec Playwright et un serveur temporaire alimenté par des données de test en mémoire. Les scripts sous `/tmp` sont spécifiques à cette session et ne font pas partie de l’image.

```sh
set -e
env PYTHONPATH=. /tmp/agui/bin/streamlit run /tmp/agweb/run.py --server.headless true --server.address 127.0.0.1 --server.port 8538 >/tmp/agserver2.log 2>&1 &
server=$!
trap 'kill "$server"' EXIT
sleep 2
/tmp/agui/bin/python /tmp/agreplay.py >/tmp/agreplay2.log 2>&1
```

Les captures 1280 × 1024, 1440 × 900 et 390 × 844 montrent la carte et la fiche, empilées sur mobile. Les contrôles ont porté sur le clic, une recherche sans résultat puis une recherche valide, le zoom préservé après actualisation, le centrage sur l’avion, le tracé, la lecture et la pause. Avec les tuiles bloquées, les 18 marqueurs de test et l’avertissement restent visibles. Sur Gold, 1 544 cellules ont été rendues dans le navigateur. Le flux LIVE externe et la charge sur EC2 restent à vérifier.

## Validation V2

Les changements portent sur `.streamlit/config.toml`, `dashboard/app.py`, les vues, les composants de navigation, de fiche et de carte, les services de lecture et de présentation, `scripts/check_dashboard.py` et les tests du dashboard. Les captures `reports/final_{clair,sombre,mobile}.png` montrent le même vol historique RYR6223.

Les 22 tests ciblés ont réussi, y compris l’intégration MongoDB isolée. La construction Docker inclut avion.png. Les contrôles du flux LIVE, des prédictions ML et de Gold ont réussi. Chrome a ouvert les six pages dans les deux thèmes et redirigé /about vers /. La sélection et la caméra sont restées stables pendant deux actualisations. Les tuiles nécessitent le réseau. Le thème est enregistré par navigateur. Le test mobile utilise une fenêtre Chrome de 390 × 844.
