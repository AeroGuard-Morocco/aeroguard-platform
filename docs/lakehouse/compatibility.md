# Compatibilité de l'environnement — Lakehouse AeroGuard (Membre 2)

Task 1, vérification d'environnement et socle Spark.

## Environnement validé

| Composant | Valeur | Statut |
|---|---|---|
| Machine | Mac Intel (x86_64), 16 Go RAM | OK |
| macOS | Version courante du poste (voir `sw_vers`) | OK |
| Java | 17 | OK — Spark 3.5.3 supporte JVM 8/11/17 |
| Python | 3.11 | OK — Spark 3.5.3 supporte 3.8–3.11 |
| PySpark | 3.5.3 | OK |
| Delta Lake (delta-spark) | 3.2.0 | OK — cible Spark 3.5.x |
| Connecteur Kafka (à venir) | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3` | Coordonnées Maven vérifiées avec `with_kafka=True`. Validation avec un broker à venir. |
| `pip check` | No broken requirements found | OK |

## Activation de l'environnement

```bash
# Java 17
export JAVA_HOME=$(/usr/libexec/java_home -v 17)

# venv AeroGuard (dans le dépôt, aucun impact sur les autres projets)
cd ~/Projects/aeroguard-platform
source .venv/bin/activate
```

## Validation du socle Spark et Delta

```bash
.venv/bin/python -m pytest tests/test_spark_session.py -v --tb=short
```

Première validation après correction des tests Delta (`5 passed in 16.26s`).
Relance après alignement des interpréteurs du driver et des workers (`5 passed in 16.40s`).

- La session Spark démarre en UTC et utilise `org.apache.spark.sql.delta.catalog.DeltaCatalog`.
- Chaque test Delta écrit trois observations dans une table temporaire propre au test. Les assertions vérifient le nombre de lignes, les valeurs relues et la présence du journal `_delta_log` en version 0.
- La requête `` DESCRIBE HISTORY delta.`<chemin>` `` retrouve l’opération `WRITE` en version 0.
- La fabrique transmet Kafka et les coordonnées Maven supplémentaires via `extra_packages`. La configuration résultante conserve les coordonnées Maven de Delta.
- En mode local, la fabrique initialise les workers avec `sys.executable`, l’interpréteur du driver. La suite vérifie ce chemin depuis un worker. Une session préexistante conserve la configuration de son contexte Spark. En mode distribué, les interpréteurs relèvent de la configuration du déploiement.

## Réglages par défaut du socle (lakehouse/spark_session.py)

| Paramètre | Valeur | Justification Mac Intel |
|---|---|---|
| `spark.master` | `local[2]` | 2 cœurs, laisse de la place à Kafka/MongoDB en Docker |
| `spark.driver.memory` | `3g` (configurable) | 16 Go au total, 3 Go pour le driver |
| `spark.sql.shuffle.partitions` | `4` | 200 par défaut = surcoût inutile sur poste |
| `spark.sql.session.timeZone` | `UTC` | cohérence des horodatages event_ts UTC |
| Connecteur Kafka | désactivé par défaut | premier usage lors de la Task 6 (ingestion streaming) |

## Limites et points ouverts

- Kafka et MongoDB **ne sont pas encore validés** (Task 6 et Task 9) : rien
  dans ce socle ne suppose leur bon fonctionnement au-delà du docker-compose
  existant.
- Le nommage des topics (`aviation.flights.raw` constaté dans le code vs
  `aviation.flights.live`/`replay` du document d'architecture) sera vérifié
  en lecture seule sur le broker lors de la Task 1 finale, puis tranché avec
  le Membre 1.
- Aucune montée de version des dépendances n'est effectuée ; les ajouts
  prévus (`pyyaml`) passeront par `requirements.txt` uniquement après
  validation.
