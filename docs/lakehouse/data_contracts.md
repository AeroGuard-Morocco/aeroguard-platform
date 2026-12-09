# Task 2.2 — Contrats de données Lakehouse

Les [résultats du profilage](data_profiling.md) décrivent les champs effectivement observés. Les contrats ci-dessous décrivent la cible proposée. Aucun traitement, contrôle DQ ou changement de producteur n’est mis en œuvre à ce stade.

| Contrat | Grain et référence |
|---|---|
| Silver Aviation | Une position par fournisseur et identifiant d’événement. [Contrat par champ](../../configs/schemas/aviation.yaml) |
| Silver Weather | Une version immuable d’une observation météo par fournisseur, cellule et heure de validité. [Contrat par champ](../../configs/schemas/weather.yaml) |
| Topics | Publication constatée et propositions de routage. [Inventaire](../../configs/topics.yaml) |

Chaque champ YAML précise la source, la cible, le type Spark, les unités, la nullabilité, le sens métier, la transformation et la validation envisagée. Dans `source`, une valeur `null` indique que l’entrée considérée ne fournit pas le champ. Les champs dérivés de l’ingestion ou du transport sont indiqués séparément. Dans les unités, `null` signifie qu’aucune unité n’est applicable ou établie. `nullable: false` désigne un champ obligatoire dans la cible proposée, y compris lorsqu’il est généré par le pipeline. Le statut `confirmé` s’appuie sur le profilage, le code ou une décision explicite de cette sous-tâche. Les validations restent prévisionnelles. `à valider` signale une information ou une convention à confirmer.

## Silver Aviation

La clé métier est **`(source, event_id)`**. Le fournisseur est `adsbexchange` pour l’historique. Le pipeline associe `opensky` au producteur Live identifié, car celui-ci ne renseigne pas `source`. Les deux producteurs calculent leur identifiant à partir de l’adresse ICAO et du temps de position. Conserver l’identifiant émis et qualifier la clé par le fournisseur permet de distinguer les observations de deux sources au même instant.

| Élément | Mapping et disponibilité |
|---|---|
| Mode de l’événement | Reprendre `mode` du payload, `replay` pour l’historique et `live` pour OpenSky. |
| Contexte d’exécution | Dériver `processing_context` du pipeline, parmi `batch`, `replay` et `live`. Un même événement historique peut passer en batch puis en rejeu sans changer de clé. |
| `event_ts` et `position_ts` | Distinguer leurs rôles dans la cible. Les deux correspondent aujourd’hui à l’unique `event_ts` fourni, issu de `int(snapshot_ts - position_age_s)` pour l’historique et d’OpenSky `s[3]` pour le Live. |
| `snapshot_ts` | Disponible uniquement dans l’historique. Préserver la fraction à la précision du timestamp Spark. |
| `last_contact` | Absent des payloads observés. Conserver `NULL` pour les entrées actuelles. |
| `ingest_ts` | Enregistrer l’heure d’ingestion dans le pipeline. Le timestamp Kafka reste une métadonnée de transport indépendante. |
| Position | Coordonnées décimales. Les domaines universels envisagés sont latitude de −90° à 90° et longitude de −180° à 180°, bornes incluses. L’emprise marocaine est un filtre source ou un indicateur de couverture. |
| Mesures aéronautiques | Reprendre les mètres et m/s déjà convertis par le normaliseur historique et la route `track` en degrés. Pour les mesures Live, conserver la valeur d’entrée et confirmer l’unité avant d’alimenter les champs canoniques concernés. Conserver séparément altitude barométrique et géométrique. |
| Mesures météo | Les 13 champs météo homonymes de l’enrichi sont facultatifs en aviation et reprennent les types et unités du contrat Weather. Lier la version météo lorsque la provenance permet de l’identifier. |

Toutes les conversions temporelles utilisent UTC. Les champs de position et d’identité obligatoires sont distincts des mesures et de l’enrichissement facultatifs. Un couple cellule–heure absent, une mesure météo manquante ou `weather_upper_match=false` n’invalide pas une position. Une jointure non exécutée laisse ses indicateurs à `NULL`. Les booléens historiques gardent leur sémantique actuelle, notamment `weather_surface_match`, qui indique la disponibilité de la température à 2 m.

## Silver Weather

La clé d’observation est **`(source, grid_id, weather_hour)`**. Plusieurs versions peuvent coexister pour cette clé. `weather_hour` est l’heure de validité, `fetched_ts` la collecte documentée et `ingest_ts` l’arrivée dans le pipeline. Dans le fichier historique, `fetched_ts` est le maximum des collectes des modèles disponibles, sans détail par modèle.

Conserver le modèle composite, les modèles de surface et d’altitude, les unités confirmées par champ et les références documentées. Le niveau 250 hPa est explicite dans les noms des variables. Le niveau de `visibility` et le référentiel de la hauteur géopotentielle restent à confirmer. Le client météo Live ne fixe pas explicitement l’unité de température et n’exporte pas les modèles. Les unités ou modèles inconnus restent inconnus. Les mesures absentes restent à `NULL`. Les valeurs présentes dont l’unité reste à valider sont conservées telles que fournies avec leur provenance.

### Identifiant de version proposé

Le profil **`weather-version-v1`** calcule un SHA‑256 hexadécimal minuscule sur une projection canonique. Il ne dépend ni d’un rang ni de l’ordre d’arrivée. Le contrat de sérialisation est le suivant.

1. Construire un tableau JSON à ordre fixe composé du littéral `weather-version-v1`, de `source`, `grid_id`, de l’heure UTC au format `YYYY-MM-DDTHH:00:00Z`, de `fetched_ts` sous forme de chaîne entière en secondes Unix ou `null`, puis de `weather_model`, `surface_model` et `upper_model`.
2. Ajouter les 13 mesures numériques fournies par la source, avant toute conversion ou mise à `NULL` liée à une unité inconnue, dans l’ordre de déclaration de [weather.yaml](../../configs/schemas/weather.yaml), de `temperature_2m` à `geopotential_height_250hPa`. Représenter un entier par sa chaîne décimale sans zéros superflus et un `DOUBLE` fini par les 16 chiffres hexadécimaux minuscules de ses octets IEEE 754 binary64 en ordre gros-boutiste. Normaliser les deux signes de zéro en zéro positif. Représenter une mesure manquante par le littéral JSON `null`.
3. Ajouter les unités et références verticales confirmées pour cette version, sous forme de deux tableaux de paires `[champ, valeur]` triées par nom de champ. Une métadonnée inconnue est omise. Produire le JSON compact en UTF‑8, sans espaces entre éléments ni saut de ligne final. Échapper les guillemets, barres obliques inverses et caractères de contrôle selon JSON, en utilisant les échappements courts usuels. Conserver les autres caractères en UTF‑8.

Une réingestion de la même projection produit le même identifiant. Une correction de mesure, un changement de modèle ou une nouvelle collecte documentée produit une version distincte, y compris si elle arrive tardivement. La projection exclut `ingest_ts`, le chemin d’entrée, le contexte d’exécution et les métadonnées Kafka. Conserver la projection et ses métadonnées sémantiques avec la version publiée. Si une unité ou une référence est confirmée après publication, publier une version avec les métadonnées corrigées sans réécrire l’identifiant existant. Une politique de sélection de version pour enrichir un vol reste à valider.

## Provenance et validations envisagées

| Sujet | Décision ou validation envisagée |
|---|---|
| Provenance | Conserver la source, le contexte, l’instant d’ingestion et le chemin d’entrée ou les métadonnées Kafka disponibles. Le topic, la partition, l’offset, la clé brute, le timestamp et son type relèvent du record Kafka. Les arrivées répétées peuvent avoir des métadonnées différentes pour une même clé métier ou version. Leur traçabilité ne change pas l’identité. |
| Contrôles structurels | Champs obligatoires renseignés, types représentables, identifiants non vides, adresse ICAO conforme, timestamps lisibles et coordonnées dans leur domaine universel. |
| Contrôles métier à confirmer | Référentiels d’altitude, sens de la route et du taux vertical, plausibilité des mesures, cohérence temporelle entre les différents instants, unités météo et tolérance à 250 hPa. |
| Couverture | Mesurer séparément la couverture de la zone, la disponibilité de surface, la disponibilité à 250 hPa et la correspondance verticale retenue. |
| Topics | Garder `aviation.flights.raw` comme constat du code. Les trois autres entrées de l’inventaire représentent des propositions de routage. |

## Décisions à valider avec le Membre 1

| Sujet | Validation attendue |
|---|---|
| Kafka | Topologie cible pour `aviation.flights.live`, `aviation.flights.replay` et `weather.hourly.raw`, coexistence avec `aviation.flights.raw`, clés, schémas et métadonnées disponibles. |
| OpenSky | Échantillon anonymisé du payload et conventions de mesure, dont les unités, les références d’altitude, la route et le taux vertical. Confirmer l’ajout éventuel de `snapshot_ts` et `last_contact`. |
| Météo | Unités retournées pour les mesures encore ambiguës et pour les températures Live. Préciser la période de précipitation, la convention de direction et les références de visibilité et de hauteur géopotentielle. |
| Version météo | Métadonnées disponibles par modèle, traitement opérationnel des corrections et arrivées tardives, choix d’une version pour l’enrichissement et tolérance d’altitude effectivement utilisée dans le lot. |
| Lot historique | Explication de l’absence aviation de juin 2018 et éventuel complément ERA5 pour le 1er décembre 2026. |
