# Silver historique

Depuis la racine du projet, après [l’ingestion Bronze](bronze_validation.md), exécuter avec Java 17 et le venv du projet les deux traitements indépendants.

```bash
export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
.venv/bin/python -m lakehouse.silver.batch weather
.venv/bin/python -m lakehouse.silver.batch aviation
.venv/bin/python -m pytest tests/test_silver.py -q
```

Chaque commande lit la table Bronze complète, applique les [contrats](data_contracts.md) et publie une table Delta locale. Les chemins et espaces de noms proviennent de [lakehouse.yaml](../../configs/lakehouse.yaml). L’option `--config` accepte un fichier de configuration alternatif. Réserver ces traitements aux historiques normalisés ADS-B Exchange et Open-Meteo en mode replay.

## Traitement

Le décodeur Python lit les objets JSON sur les exécuteurs Spark. Les champs absents restent nuls. Une valeur présente incompatible avec le type attendu, y compris une mesure facultative non finie, entraîne un rejet. La source et le mode doivent correspondre à Bronze. La quarantaine conserve la charge brute et les motifs, avec une identité fondée sur l’espace de noms, le contexte batch et le `technical_id` Bronze. Elle est créée au premier rejet. Les avertissements seuls laissent passer la ligne.

Après validation, chaque groupe conserve la première ligne par ordre croissant de temps d’ingestion, empreinte de fichier, numéro de ligne puis identifiant technique. Le MERGE insère les clés absentes. Une clé publiée garde donc sa première valeur même si un lot ultérieur contient une correction.

- En aviation, la clé est `(source, event_id)`. Les champs météo restent nuls dans cette table de base. La table enrichie est publiée séparément.
- En météo, la clé est `weather_version_id`. Une correction de mesure ou une nouvelle collecte crée une autre version. La projection JSON du profil `weather-version-v1` reste consultable dans `weather_projection`. Les niveaux sont libellés `2 m`, `10 m`, `MSL` et `250 hPa`. Les unités proviennent des métadonnées replay du contrat.

Les écritures de quarantaine et de Silver sont deux transactions distinctes. En cas d’interruption, relancer le traitement avec les mêmes chemins et le même espace de noms. Le rapport JSON compte les lignes du lot avant écriture. Le nombre de clés valides distinctes (`unique_valid`) reste stable à la relance. Les insertions effectives figurent dans la métrique Delta `numTargetRowsInserted`.

## Premier chargement local

| Historique | Lignes Bronze | Rejets | Avertissements | Doublons valides | Insertions Delta |
|---|---:|---:|---:|---:|---:|
| Aviation | 109 892 | 0 | 0 | 0 | 109 892 |
| Météo | 46 080 | 0 | 0 | 0 | 46 080 |

## Enrichissement historique des positions

Une fois les deux tables alimentées, lancer depuis la racine du dépôt avec Java 17.

```bash
.venv/bin/python -m lakehouse.silver.enrich --verify
```

La commande publie une troisième table Delta dans `data/lakehouse/silver/aviation_enriched`. Les tables d’entrée restent intactes. Avec `--verify`, la publication est bloquée si la comparaison avec `data/processed/history_enriched.jsonl` échoue. Sans cette option, le fichier de référence est inutile. Le contrôle compare dans les deux sens les clés aviation et les 24 champs d’enrichissement historiques, répétitions comprises. La référence ne contient pas l’identifiant de version météo.

La jointure gauche utilise la partie entière inférieure de chaque coordonnée et l’heure UTC de `event_ts`. Pour chaque cellule et heure du fournisseur configuré, la collecte la plus récente prévaut. Une date inconnue passe après les dates connues. En cas d’égalité, le plus grand identifiant de version dans l’ordre lexicographique départage les lignes. Cette règle rétrospective peut utiliser des observations collectées après le vol. Elle ne convient pas à une simulation des données disponibles en temps réel.

Une température à 2 m présente suffit pour la correspondance de surface. La correspondance à 250 hPa exige un avion explicitement en vol, le vent et la température à ce niveau, et un écart absolu entre altitude géométrique et hauteur géopotentielle inférieur ou égal à la tolérance configurée. Sans observation, les deux indicateurs sont faux et les mesures restent nulles. Le MERGE insère les nouvelles positions et actualise celles dont la version ou les champs météo ont changé. Il ne supprime pas les positions disparues de la source.

Le premier contrôle avec une tolérance de 1 000 m retrouve une observation météo pour chacune des 109 892 positions, avec 108 256 correspondances de surface et 31 692 en altitude. Aucune ligne manquante ou supplémentaire après comparaison des champs. Cette concordance valide le résultat sur le lot disponible. Les cas de versions concurrentes sont couverts par le test synthétique.

Sur ce lot local, Delta 3.2 a recopié les deux fichiers lors d’un MERGE sans modification logique. Pour éviter cette réécriture, le traitement compare d’abord les clés, les champs météo et les identifiants de version à la table cible. Lorsque toutes les lignes calculées y figurent déjà, le rapport indique `merge_skipped: true`. Ce contrôle suppose une exécution séquentielle et ajoute une lecture de la cible.

## Validation finale du J2

Après la [reconstruction Bronze](bronze_validation.md) et les trois publications Silver, exécuter les commandes suivantes depuis la racine avec Java 17.

```bash
.venv/bin/python -m pytest -q --tb=short
env PYTHONPATH=. .venv/bin/python -B tests/validate_silver_history.py
```

Le second contrôle lit les cinq tables Delta publiées. Il vérifie les volumes et l’unicité des clés, la conservation des identifiants techniques Bronze, la présence de chaque version météo à la cellule et à l’heure associées, puis la concordance de la table enrichie avec le fichier de référence. Les volumes attendus et la couverture complète en cellule–heure sont propres au lot historique du J2. Un autre périmètre de données nécessite de réexaminer ces attentes.
