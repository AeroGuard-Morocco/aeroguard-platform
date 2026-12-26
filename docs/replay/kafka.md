# J3 — Rejeu local Kafka

Exécuter les commandes depuis la racine avec les dépendances du projet. La simulation par défaut lit les deux JSONL de [lakehouse.yaml](../../configs/lakehouse.yaml) sans ouvrir de connexion. Les fichiers doivent contenir les données Git LFS réelles. Aucune table Spark n’est requise.

```bash
.venv/bin/python -m replay.simulator
.venv/bin/python -m replay.simulator --date 2017-01-01
docker compose up -d kafka
env PYTHONPATH=. .venv/bin/python -B tests/validate_replay.py
```

Le contrôle d’intégration ajoute des messages aux topics locaux préfixés par `test.j3.`. Il relève les offsets de fin avant publication, vérifie le nombre de nouveaux messages, puis compare clés et valeurs octet par octet dans chaque partition. Lancer un seul contrôle à la fois. Les messages de test restent dans le volume Kafka.

## Publication applicative explicite

```bash
.venv/bin/python -m replay.simulator --publish --date 2017-01-01 --speed 60 --max-wait 2
```

La destination est définie par `--servers`, puis `KAFKA_BOOTSTRAP_SERVERS`, avec `localhost:9092` par défaut. Sur Docker Compose local, le client utilise IPv4. La commande crée les topics absents avec une partition et un réplica pour le broker unique. Elle ne modifie pas les topics existants. Les routes de [topics.yaml](../../configs/topics.yaml) restent des propositions pour le déploiement partagé.

| Topic | Clé UTF-8 | Valeur JSON |
|---|---|---|
| aviation.flights.replay | icao24 | Position normalisée historique, avec event_id et event_ts |
| weather.hourly.raw | grid_id | Observation historique avec weather_version_id calculé selon le profil Silver |

Le producteur Live continue à utiliser `aviation.flights.raw`. Le rejeu conserve `mode=replay`, les sources et les temps historiques. Le timestamp Kafka correspond à la publication. Pour les fenêtres événementielles, utiliser les temps du payload.

Les observations météo sont triées en mémoire. Le simulateur lit les positions en flux, vérifie leur ordre et fusionne les deux séquences selon l’heure UTC. À égalité, il soumet la météo en premier. Kafka garantit l’ordre au sein d’une partition. Un consommateur des deux topics doit gérer les arrivées décalées.

- `--date` filtre un jour UTC. `--limit` borne le nombre total de messages après fusion. Les premières heures peuvent contenir uniquement de la météo.
- `--speed 60` ramène une minute historique à une seconde. `--max-wait 2` plafonne chaque intervalle à deux secondes. `--speed 0` désactive les pauses. La simulation sans publication ne temporise jamais.
- Les compteurs de publication reposent sur les confirmations du broker. Une erreur de livraison ou une file non vidée provoque un échec. Des messages peuvent déjà avoir été confirmés. L’idempotence Kafka couvre les tentatives internes du producteur. Une nouvelle exécution republie le lot. Dédupliquer en aval avec les clés métier Silver.

## Validation locale

Le parcours complet à blanc a compté 109 892 positions et 46 080 observations météo. Le test Kafka 3.8.1 du 1er janvier 2017 a confirmé et relu 267 positions et 384 observations sur les deux topics de test. Les tests sans broker se lancent avec `.venv/bin/python -m pytest tests/test_replay.py -q`.

## Rejeu intégral du J3

```bash
env PYTHONPATH=. .venv/bin/python -B tests/validate_replay.py --full
```

Cette commande ajoute 155 972 messages aux deux topics de test sur le broker local. Elle exige une partition par topic et un accès exclusif en écriture pendant la mesure. Elle prépare le lot en mémoire avant le chronométrage. Le simulateur publie à vitesse maximale avec confirmation de toutes les écritures. Le consommateur démarre ensuite aux offsets relevés avant l’envoi. Il vérifie la continuité des offsets jusqu’aux bornes de fin exclusives. Le contrôle final compare chaque clé et chaque valeur dans l’ordre de sa partition.

| Topic de test | Intervalle d’offsets | Confirmés | Relus | Identités distinctes | Doublons |
|---|---|---:|---:|---:|---:|
| test.j3.aviation.flights.replay | [267, 110159[ | 109 892 | 109 892 | 109 892 | 0 |
| test.j3.weather.hourly.raw | [384, 46464[ | 46 080 | 46 080 | 46 080 | 0 |

Les identités contrôlées sont le couple `(source, event_id)` et `weather_version_id`. Les offsets excluent les 651 messages du premier essai. Les deux essais se recouvrent donc sur le premier jour si un consommateur repart du début des topics.

Sur une exécution locale Kafka 3.8.1, la publication avec confirmations a pris 0,7882 s (197 893 messages/s). La relecture avec vérification des offsets a pris 0,8390 s (185 900 messages/s). Ces mesures séparées excluent la préparation des JSONL, la création des topics et la comparaison finale des contenus et identités. Elles décrivent un lot en mémoire sur un seul broker. Elles ne permettent pas d’estimer un débit soutenu en production.
