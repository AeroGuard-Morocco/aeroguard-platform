# J4.2 — Silver Streaming du rejeu historique

La requête lit la table [Bronze Kafka](bronze_streaming.md) en ajout avec Spark Structured Streaming. Une fois cette table créée, Silver peut traiter les données déjà capturées même si Kafka est arrêté.

Depuis la racine du projet avec Java 17 et le venv, traiter le flux de test disponible puis quitter.

```bash
export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
.venv/bin/python -m streaming.silver test --available-now
```

Pour suivre le rejeu applicatif en continu, démarrer Bronze sur le flux replay puis lancer dans un autre terminal la commande suivante.

```bash
.venv/bin/python -m streaming.silver replay
```

Le déclenchement continu est configuré toutes les dix secondes. Les sorties de chaque flux sont indépendantes. Les chemins de base figurent dans [lakehouse.yaml](../../configs/lakehouse.yaml).

| Usage | Chemin |
|---|---|
| Entrée Delta | `data/lakehouse/bronze/kafka/<flux>` |
| Sorties Delta | `data/lakehouse/silver/kafka/<flux>/{aviation,weather}` |
| Rejets Delta | `data/lakehouse/quarantine/kafka/<flux>/{aviation,weather}` |
| Checkpoint Spark | `data/checkpoints/silver/kafka/<flux>` |

## Règles de traitement

Chaque micro-lot est réparti selon le topic. Un topic inconnu interrompt le traitement pour éviter de sauter des messages. Le décodeur relit les octets UTF-8, applique les [contrats historiques](data_contracts.md) et vérifie la source et le mode replay. La clé Kafka doit correspondre à l’adresse ICAO normalisée ou à la cellule météo. La version météo fournie doit concorder avec le calcul canonique Silver. Les messages Live nécessitent un adaptateur distinct. Sur le topic météo partagé, un message Live sera rejeté par ce traitement historique.

Les rejets conservent les octets et les motifs en quarantaine dès la première erreur. Leur identité inclut le flux, le jeu de données, le topic, la partition et l’offset. Les avertissements seuls permettent la publication. Les lignes valides conservent leurs coordonnées Kafka et l’instant d’ingestion Bronze.

Dans chaque micro-lot, la première occurrence valide est choisie par instant d’ingestion puis par topic, partition et offset. Un MERGE Delta conserve ensuite la première occurrence publiée pour chaque couple source et event_id aviation ou chaque weather_version_id. Une version météo corrigée peut donc coexister avec la précédente.

Les écritures en quarantaine et dans les deux tables Silver sont des transactions distinctes. Relancer avec le même checkpoint après une interruption. Les MERGE rendent la répétition d’un micro-lot sans effet sur les clés déjà publiées. Conserver ensemble les tables et leur checkpoint et utiliser un seul processus par flux.

## Contrôle du lot J3

```bash
env PYTHONPATH=. .venv/bin/python -B tests/validate_streaming_silver.py
```

Le contrôle suppose les tables Silver batch J2 et le rejeu J3 complet dans Bronze test. Il traite deux fois les données disponibles avec le même checkpoint, compare les volumes et les clés au batch, recherche les coordonnées Kafka orphelines et vérifie l’absence de rejets.

| Flux test | Bronze | Silver après reprise | Répétitions écartées |
|---|---:|---:|---:|
| Aviation | 110 159 | 109 892 | 267 |
| Météo | 46 464 | 46 080 | 384 |
| Total | 156 623 | 155 972 | 651 |

Ces contrôles portent sur les clés métier et la provenance. La jointure météo en streaming reste une étape distincte.

## J4.3 — Enrichissement Aviation × Weather

Une fois les deux tables Silver du flux créées, exécuter depuis la racine avec Java 17.

```bash
.venv/bin/python -m streaming.enrich test --available-now
env PYTHONPATH=. .venv/bin/python -B tests/validate_streaming_enrichment.py
```

Pour suivre les publications applicatives en continu, utiliser `.venv/bin/python -m streaming.enrich replay`. Le déclenchement est configuré toutes les dix secondes. Utiliser un seul processus par flux. La table de sortie est `data/lakehouse/silver/kafka/<flux>/aviation_enriched`. Son checkpoint distinct se trouve dans `data/checkpoints/enrichment/kafka/<flux>`.

### Traitement des arrivées tardives

La requête suit les ajouts dans les deux tables Delta. Chaque micro-lot rassemble les couples `grid_id` (STRING) et `weather_hour` (TIMESTAMP UTC) touchés par les nouvelles positions ou observations. La cellule est calculée par arrondi inférieur de chaque coordonnée. L’heure correspond au début de l’heure de `event_ts`. Dans foreachBatch, les deux tables sont relues pour ces couples. La jointure gauche et la sélection des versions utilisent les [règles du batch](silver_batch.md).

- Une position sans météo est publiée immédiatement avec des mesures nulles et les indicateurs à faux.
- À l’arrivée de la météo, le MERGE actualise la position sur la clé `(source, event_id)`. Si la météo arrive en premier, elle reste disponible pour les prochaines positions.
- Une correction plus récente remplace les valeurs associées. Une collecte plus ancienne reçue ensuite ne remplace pas la version retenue. La date de collecte prime, puis l’identifiant de version départage les égalités.

Le traitement rétrospectif n’impose pas de délai maximal aux observations. Il dépend de la conservation des lignes Silver. Les lectures de tables peuvent parcourir l’historique local même si la jointure ne concerne qu’une partie des cellules. Cette première version suppose des sources en ajout uniquement et ne propage pas les suppressions. Une modification des règles de sélection ou de tolérance nécessite un recalcul historique avec un nouveau checkpoint.

Le contrôle J4.3 compare dans les deux sens les clés aviation, les 24 champs d’enrichissement et l’identifiant de version météo avec la table batch J2. Il vérifie aussi l’unicité des positions et la stabilité de la version Delta après une relance sans nouvel événement. Lancer ce contrôle sur le flux test complet et sans publications simultanées.

Sur le rejeu J3, les 109 892 positions sont uniques et associées à une version météo. On retrouve 108 256 correspondances de surface et 31 692 en altitude. Aucun écart avec le batch J2 ni nouvelle version Delta à la reprise sans données supplémentaires.
