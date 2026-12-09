# Task 3.5 — Validation finale de Bronze Batch

L’ingestion du 9 décembre 2026 a chargé **155 972 observations** avec le venv Python 3.11 et Java 17. Le contrôle final en lecture seule a confirmé l’état des deux tables sans relancer l’ingestion historique. Les [chemins et espaces de noms](../../configs/lakehouse.yaml) sont ceux utilisés pour les quatre exécutions.

## Résultats mesurés

| Indicateur | Aviation, ingestion | Aviation, relance | Météo, ingestion | Météo, relance |
|---|---:|---:|---:|---:|
| Lignes physiques source | 109 892 | 109 892 | 46 080 | 46 080 |
| Lignes lues | 109 892 | 109 892 | 46 080 | 46 080 |
| Lignes insérées | 109 892 | 0 | 46 080 | 0 |
| Lignes déjà présentes | 0 | 109 892 | 0 | 46 080 |
| Lignes dans Delta | 109 892 | 109 892 | 46 080 | 46 080 |
| `technical_id` distincts | 109 892 | 109 892 | 46 080 | 46 080 |
| `technical_id` à NULL | 0 | 0 | 0 | 0 |
| Lignes vides / JSON malformés | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| Version Delta | 11 | 11 | 5 | 5 |
| Fichiers Parquet de données | 11 | 11 | 5 | 5 |
| Volume des fichiers, journaux compris | 27 029 619 octets | 27 029 619 octets | 7 130 339 octets | 7 130 339 octets |
| Durée mesurée par la CLI | 64,69 s | 31,67 s | 34,76 s | 19,33 s |

**100 % des identités techniques sont distinctes**, y compris sur l’union des deux tables. Les deux répertoires `_delta_log` sont présents. Le journal aviation contient une création et 11 `MERGE` d’insertion. Le journal météo contient une création et 5 `MERGE` d’insertion. Les relances n’ont créé aucune transaction. Le volume aviation inclut un checkpoint Parquet dans le journal, en plus des 11 Parquet de données.

Les empreintes SHA-256 des fichiers sources sont identiques avant l’ingestion, après les relances et lors de la revue finale.

| Fichier | SHA-256 |
|---|---|
| `data/raw/history_normalized.jsonl` | `7a0dba650ed1fb3494d8c10258f3497a11d836d91ac397f9598dcf3c3166e30a` |
| `data/weather/replay.jsonl` | `688bff660d4ec6049033e734e5ffabffd9caf7df47f1c01e0e78dd06712fca65` |

La comparaison ligne à ligne a vérifié la conservation exacte de `raw_payload`, la correspondance de `line_no` avec le fichier, les empreintes et le recalcul de chaque identifiant. L’empreinte calculée à partir de toutes les colonnes Bronze, dont `ingest_ts`, est identique avant et après chaque relance. Les tests sur fichiers temporaires couvrent la conservation des lignes vides et malformées.

## Identité, reprise et destinations

- Le lecteur calcule `technical_id` à partir de la version de la convention d’identité, de l’espace de noms, du SHA-256 des octets et du numéro de ligne physique. Le `MERGE` utilise cette clé seule. Le chemin et `ingest_ts` restent des métadonnées. Une ligne identique à une autre position physique conserve une identité distincte.
- La reprise se fait par groupe Delta validé. Avec le même fichier immuable et le même espace de noms, un redémarrage reparcourt le fichier, ignore les groupes déjà présents et insère les lignes manquantes. Une interruption entre deux groupes laisse les transactions précédentes en place.
- L’ingestion résout les chemins pour refuser une destination qui chevauche la source ou se trouve dans une autre table Delta. Elle refuse un répertoire non vide qui ne correspond pas à une table Delta et vérifie les champs, types et la nullabilité d’une table existante. Ce contrôle de schéma ne distingue pas à lui seul deux tables compatibles destinées à des flux différents. Conserver une destination dédiée par flux.
- Les destinations étaient absentes avant l’ingestion et distinctes des sources. Les tables et leurs journaux sont couverts par la règle `data/` de `.gitignore`.

### Entrées mutables

Les deux passes s’effectuent sur le même descripteur. Une vérification basée sur la taille et les dates de modification et de changement intervient après le calcul de l’empreinte, puis en fin de lecture. Sur fichier temporaire, une modification provoquée juste après le calcul a déclenché une erreur avant la première ligne. Une modification provoquée pendant la lecture a déclenché une erreur en fin d’itération.

Ce contrôle ne fournit pas un instantané des octets ni une transaction unique pour tout le fichier. Si le contenu change pendant la seconde passe, certains groupes peuvent être validés sous l’ancienne empreinte avant la détection. Une relance sur le fichier modifié produit une nouvelle empreinte et ne répare pas ces groupes. Publier un fichier finalisé, le rendre immuable pendant l’ingestion et conserver sa version originale pour la reprise. Après un incident de mutation, relever l’empreinte et les versions Delta concernées avant toute relance ou correction.

### Limites locales et conditions pour distribuer la lecture

Le driver doit pouvoir ouvrir et repositionner le fichier. Il lit les octets deux fois et convertit les lignes en DataFrames par lots. La configuration actuelle regroupe jusqu’à dix lots de 1 000 lignes par `MERGE`. La mémoire dépend donc aussi de la longueur des lignes. Ce modèle convient aux volumes historiques mesurés. Le coût de la lecture côté driver et de la recherche des clés existantes par groupe augmente avec le volume.

Une future lecture distribuée devra accéder à une version immuable de chaque fichier sur un stockage commun aux exécuteurs. Un manifeste devra fournir une empreinte SHA-256 validée des octets de cette version. La lecture par plages devra préserver les frontières LF/CRLF et les lignes vides, et calculer des positions globales indépendantes du découpage Spark et des relances. Pour réutiliser la convention actuelle, chaque ligne doit retrouver son numéro physique d’origine. Un passage à des offsets d’octets exigerait une nouvelle version explicite de la convention et un plan de compatibilité avec les clés déjà enregistrées. La reprise et la concurrence d’écriture devront être vérifiées sur le stockage Delta cible.

## Reconstruire Bronze localement

Depuis la racine du dépôt, utiliser Java 17 et le venv du projet avec PySpark, Delta Lake et PyYAML. Sur macOS, `/usr/libexec/java_home -v 17` fournit le chemin de Java 17. Récupérer le contenu réel des deux fichiers Git LFS si le clone contient uniquement les pointeurs, puis comparer leurs empreintes aux valeurs ci-dessus.

```bash
export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
git lfs pull --include="data/raw/history_normalized.jsonl,data/weather/replay.jsonl" --exclude=""
shasum -a 256 data/raw/history_normalized.jsonl data/weather/replay.jsonl
git check-ignore -v data/lakehouse/bronze/aviation data/lakehouse/bronze/weather
.venv/bin/python -m lakehouse.bronze.batch_ingest aviation
.venv/bin/python -m lakehouse.bronze.batch_ingest weather
```

Sur une destination absente, ces commandes créent les tables locales. Sur les mêmes tables et avec les mêmes entrées, elles doivent afficher `rows_inserted: 0`. Pour reconstruire une copie séparée, utiliser `--config` avec deux nouvelles destinations locales et les mêmes espaces de noms. Les tables existantes peuvent rester en place.

## Suite de vérification

Résultat de la revue finale avec Java 17 et le venv du projet — **31 tests réussis en 48,21 s**. L’essai de reprise et les contrôles de destinations incompatibles utilisent des tables et fichiers temporaires.

```bash
.venv/bin/python -m pytest tests/test_bronze_ingest.py tests/test_bronze_reader.py tests/test_quarantine.py tests/test_dq_reporting.py tests/test_dq_rules.py tests/test_spark_session.py -v --tb=short
```
