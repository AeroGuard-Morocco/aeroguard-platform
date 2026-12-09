# Task 3.1 et 3.2 — Conception Bronze et lecteur JSONL

Bronze conserve une observation par **ligne physique** et sa provenance. Le lecteur traite le fichier comme du texte UTF-8 et émet des DataFrames PySpark bornés avec un schéma explicite. Il conserve le contenu JSON sans le parser, y compris les lignes malformées, les lignes vides et les observations métier répétées.

## Sources et stockage proposé

| Flux | Entrée | Source / mode | Espace de noms | Destination future |
|---|---|---|---|---|
| Aviation | `data/raw/history_normalized.jsonl` | `adsbexchange` / `replay` | `aviation.adsbexchange.history` | `data/lakehouse/bronze/aviation` |
| Météo | `data/weather/replay.jsonl` | `open_meteo` / `replay` | `weather.open_meteo.history` | `data/lakehouse/bronze/weather` |

Les entrées et destinations figurent dans [lakehouse.yaml](../../configs/lakehouse.yaml). Les chemins par défaut sont relatifs à la racine de travail du projet. `history_enriched.jsonl` reste une référence de validation pour le futur enrichissement Silver. Les petites tables historiques sont prévues sans partitionnement physique, avec `partition_by: []`. La règle `data/` de `.gitignore` couvre les deux destinations, y compris les futurs journaux Delta et fichiers Parquet.

## Schéma commun Bronze

| Champ | Type Spark | Origine et sens |
|---|---|---|
| `raw_payload` | `STRING` | Contenu textuel exact de la ligne UTF-8, sans son séparateur de ligne. Une ligne vide donne une chaîne vide. |
| `source_file` | `STRING` | Chemin du fichier passé au lecteur sous forme textuelle. Il peut être relatif. |
| `file_fingerprint` | `STRING` | SHA-256 hexadécimal des octets du fichier entier. |
| `line_no` | `LONG` | Numéro de ligne physique à partir de 1. Les lignes vides entrent dans le comptage. |
| `technical_id` | `STRING` | SHA-256 hexadécimal de l’identité de la ligne. |
| `ingest_ts` | `TIMESTAMP` | Instant de lecture UTC commun aux lignes d’une lecture du fichier. |
| `source` | `STRING` | Fournisseur issu de la configuration du flux. |
| `mode` | `STRING` | Mode déclaré pour le flux. Pour ces sources, il vaut `replay`, y compris en exécution batch. |

Les huit champs sont non nullables. Le lecteur tire `source` et `mode` de la configuration pour pouvoir annoter aussi une ligne malformée, sans modifier le texte source ni ajouter de valeurs métier. Le parseur en aval pourra comparer ces métadonnées au contenu du payload.

## Lecture et identité technique

1. `iter_jsonl_records()` calcule l’empreinte du fichier en binaire par blocs de 1 Mio, puis revient au début du même descripteur et lit une ligne à la fois. La mémoire utilisée par cet itérateur dépend de la taille d’un bloc et de la plus longue ligne.
2. `iter_bronze_frames()` convertit au plus `batch_size` lignes à la fois en DataFrame muni de `BRONZE_SCHEMA`. La valeur proposée est 1 000. Consommer les DataFrames successivement pour conserver cette borne. L’ordre métier se retrouve par `line_no` et le schéma Spark n’impose aucun ordre physique.
3. `technical_id` est le SHA-256 UTF-8 du tableau JSON compact `["bronze-jsonl-v1", source_namespace, file_fingerprint, line_no]`. Le chemin et l’instant d’ingestion sont exclus de cette projection. Deux copies octet pour octet dans le même espace de noms produisent les mêmes identités. Deux lignes identiques à des positions physiques différentes produisent des identités distinctes.

L’entrée doit être immuable pendant les deux passes. Le lecteur vérifie la taille et les dates de modification et de changement du descripteur après l’empreinte et en fin de lecture. Si le fichier change, la lecture est considérée comme échouée et des lots peuvent déjà avoir été émis. Une modification d’octets, même limitée aux fins de ligne, change l’empreinte et renouvelle les identités de ce fichier. Pour l’aviation, `(source, event_id)` reste la clé métier du contrat Silver. Pour la météo, `weather_version_id` identifie une version métier distincte de la ligne Bronze.

### Cas de lecture

| Cas | Comportement |
|---|---|
| Ligne JSON malformée, vide ou composée d’espaces | Préservée telle quelle, avec sa position physique. |
| LF et CRLF | Séparateurs reconnus et retirés de `raw_payload`. L’empreinte couvre leurs octets d’origine. Un CR isolé reste dans le contenu. |
| Dernière ligne sans saut de ligne | Conservée. Un séparateur final ne crée pas de ligne supplémentaire. |
| UTF-8 | Décodage strict. Les caractères Unicode, espaces et éventuel BOM sont conservés. Une séquence UTF-8 invalide arrête la lecture avec le chemin et le numéro de ligne, pour éviter le remplacement silencieux d’octets. |
| Fichier vide | Zéro ligne et zéro DataFrame émis. |
| Fichier absent | `FileNotFoundError` avec le chemin demandé. |
| Pointeur Git LFS standard | `GitLFSPointerError` avant émission. Le lecteur reconnaît l’en-tête de version, l’identifiant SHA-256 et la taille du pointeur. |

## Compatibilité avec la quarantaine

Un futur appel à `write_quarantine()` pourra passer `record_id_column="technical_id"`, reprendre `source_namespace` de la configuration et fournir `processing_context="batch"`. Le lecteur fournit déjà le payload et les métadonnées nécessaires pour conserver la provenance d’un rejet sans identifiant métier. La quarantaine calcule ensuite sa propre clé, qui inclut le contexte d’exécution. Elle reçoit des données annotées par les règles DQ en aval.

## Périmètre actuel

Les deux passes du lecteur utilisent un fichier local ou monté accessible au driver. Les tests utilisent exclusivement de petits fichiers temporaires. Les sous-tâches 3.1 et 3.2 couvrent le lecteur, le schéma et la configuration proposée. L’écriture et le `MERGE` Delta, le suivi des lots, les règles métier et l’enrichissement relèvent des étapes suivantes.
