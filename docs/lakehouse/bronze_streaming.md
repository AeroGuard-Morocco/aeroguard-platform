# J4 — Capture Kafka en Bronze

Depuis la racine du dépôt, utiliser Java 17, le venv du projet et le broker Kafka de Docker Compose. Spark récupère son connecteur Kafka via Ivy au premier démarrage. Les topics doivent déjà exister et contenir les messages à tester. Voir le [rejeu J3](../replay/kafka.md).

```bash
export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
docker compose up -d kafka
.venv/bin/python -m streaming.bronze test --available-now
```

Sans `--available-now`, Spark traite les nouveaux messages par micro-lots toutes les dix secondes jusqu’à interruption. Avec cette option, il traite les données disponibles au lancement puis s’arrête. La limite configurée est de 50 000 offsets par déclenchement. Le broker par défaut est `localhost:9092`, modifiable par `KAFKA_BOOTSTRAP_SERVERS` ou `--servers`.

| Flux | Abonnements |
|---|---|
| test | test.j3.aviation.flights.replay et test.j3.weather.hourly.raw |
| replay | aviation.flights.replay et weather.hourly.raw |
| live | aviation.flights.raw |

La configuration des topics provient de [topics.yaml](../../configs/topics.yaml). Le flux désigne un abonnement. Le topic météo partagé peut transporter plusieurs modes. Silver devra tenir compte du contenu du message.

## Stockage et reprise

Chaque flux écrit en ajout dans `data/lakehouse/bronze/kafka/<flux>` avec son propre checkpoint dans `data/checkpoints/bronze/kafka/<flux>`. Ces racines sont configurées dans [lakehouse.yaml](../../configs/lakehouse.yaml). Les tables historiques batch restent indépendantes.

Le premier démarrage commence aux premiers offsets disponibles. Les suivants utilisent le checkpoint. Spark échoue si une perte d’offsets est détectée. Conserver ensemble table et checkpoint, avec un seul processus actif par flux. Pour changer de cluster ou relire des topics recréés, utiliser une nouvelle paire de chemins. Les contrôles de présence des répertoires ne détectent pas toutes les incompatibilités de contenu.

Une ligne représente un message identifié dans le cluster par topic, partition et offset. Elle conserve la clé binaire, les en-têtes, le timestamp Kafka et son type, ainsi que le temps d’ingestion Spark. Les octets de `raw_value` font foi. La colonne `raw_payload` facilite la lecture texte. Les valeurs nulles, les JSON invalides et les répétitions métier à des offsets différents restent dans Bronze.

## Validation locale

```bash
env PYTHONPATH=. .venv/bin/python -B tests/validate_streaming_bronze.py
```

Ce contrôle écrit dans le flux test. Il suppose les deux topics J3 alimentés, sans expiration, compaction ni publication concurrente. Il relève les bornes Kafka, exécute deux fois la requête avec le même checkpoint et compare les bornes, volumes et nombres d’offsets distincts par partition.

Après l’essai de 651 messages et le rejeu complet de 155 972 événements, quatre micro-lots ont écrit 110 159 positions et 46 464 observations météo. La seconde exécution conserve ces 156 623 lignes sans répéter d’offset. Ce test couvre la reprise après arrêt normal sur les topics de test.
