# Task 2.5 — Validation Data Quality sur l’historique

Exécution locale du 9 décembre 2026 avec Java 17, Python 3.11, PySpark 3.5.3 et Delta Lake 3.2.0. **30 000 observations ont été analysées**, à raison de 10 000 par source, avec **100 % de validité après mapping**. L’aviation enrichie compte **144 avertissements météo**.

## Méthode et reproductibilité

Le [script de validation](../../tests/validate_dq_history.py) compte les lignes en lecture progressive, puis tire jusqu’à 10 000 numéros de ligne distincts par fichier avec `random.Random(2505)`. Une seconde lecture progressive extrait les lignes sélectionnées, dans leur ordre d’origine. Les deux fichiers aviation ont la même longueur et le même ordre, donc leurs échantillons sont appariés. Les résultats décrivent les échantillons et les contrôles implémentés.

```bash
PYTHONPATH=. .venv/bin/python -B tests/validate_dq_history.py
.venv/bin/python -m pytest tests/test_quarantine.py tests/test_dq_reporting.py tests/test_dq_rules.py tests/test_spark_session.py -v --tb=short
```

Le script construit les colonnes d’après les deux YAML, utilise `validate_aviation()` ou `validate_weather()`, puis compare les comptes de `split_observations()` à ceux de `build_dq_report()`. Le JSON du rapport et les tables de quarantaine de l’essai sont temporaires. Aucun pipeline persistant n’est exécuté.

| Élément | Mapping temporaire |
|---|---|
| Horodatages | Conversion des secondes Unix en UTC, avec fraction conservée jusqu’à la microseconde, et parsing strict de l’heure météo `YYYY-MM-DDTHH`. Pour l’aviation historique, `position_ts` reprend l’instant déjà porté par `event_ts`. |
| Ingestion et provenance | `ingest_ts` est l’instant réel de cette ingestion de validation, `processing_context=batch` décrit l’exécution et `mode=replay` reste la valeur source. Le chemin et le numéro de ligne d’origine identifient l’occurrence technique. |
| Aviation | Renommage des mesures déjà normalisées et conversion d’un indicatif vide en `NULL`. Le temps du dernier contact et les métadonnées Kafka absentes restent à `NULL`. L’identifiant de version météo de l’aviation enrichie reste à `NULL`, car le fichier ne l’expose pas. |
| Météo | Dérivation de `weather_version_id` par le SHA-256 canonique `weather-version-v1`. Les seules unités inscrites sont les °C et m/s confirmés par le contrat historique. La référence documentée de 250 hPa est inscrite pour les cinq variables de ce niveau. Les modèles viennent des données sources. |
| Valeurs manquantes | Les mesures et métadonnées facultatives sans valeur restent à `NULL`. Le JSON original est conservé pour vérifier la restitution des rejets. |

## Résultats par source

| Source | Analysées | Valides | Taux de validité | Rejets | Taux de rejet | Observations avec avertissement | Distribution des motifs |
|---|---:|---:|---:|---:|---:|---:|---|
| `data/raw/history_normalized.jsonl` | 10 000 | 10 000 | 100 % | 0 | 0 % | 0 | Aucune erreur ni aucun avertissement |
| `data/processed/history_enriched.jsonl` | 10 000 | 10 000 | 100 % | 0 | 0 % | 144 (1,44 %) | Aucune erreur. `weather_surface_unavailable` : 144. |
| `data/weather/replay.jsonl` | 10 000 | 10 000 | 100 % | 0 | 0 % | 0 | Aucune erreur ni aucun avertissement |

Pour chaque source, la séparation et le rapport donnent bien **10 000 = 10 000 + 0**. Aucun exemple de rejet source n’est disponible sur les trois échantillons mappés.

### Couverture météo

Chaque pourcentage a pour dénominateur les 10 000 observations de la source concernée. Le brut aviation ne contient aucun champ de mesure météo.

| Indicateur | Aviation enrichie | Météo Replay |
|---|---:|---:|
| Sept mesures de surface disponibles | 9 856 (98,56 %) | 9 919 (99,19 %) |
| Cinq mesures à 250 hPa disponibles | 7 825 (78,25 %) | 5 796 (57,96 %) |
| Surface et niveau 250 hPa complets | 7 681 (76,81 %) | 5 715 (57,15 %) |
| Visibilité disponible | 7 825 (78,25 %) | 5 796 (57,96 %) |
| Provenance de collecte météo renseignée dans la ligne enrichie | 10 000 (100 %) | Sans objet |
| Écart avion–hauteur géopotentielle renseigné | 7 244 (72,44 %) | Sans objet |
| Correspondance altitude retenue par l’enrichissement historique | 2 911 (29,11 %) | Sans objet |

Les 144 avertissements de l’enrichi correspondent à l’absence de température de surface selon l’indicateur source. Les lignes météo Replay ont chacune au moins une mesure. L’absence d’un groupe de mesures sur une partie des lignes relève de la couverture, avec des proportions différentes selon le fichier et son grain.

### Observations source hors rejet bloquant

| Observation | Brut aviation | Aviation enrichie | Interprétation |
|---|---:|---:|---|
| Indicatif vide ou nul après normalisation | 356 (3,56 %) | 356 (3,56 %) | Champ facultatif. |
| Altitude barométrique à `NULL` | 242 (2,42 %) | 242 (2,42 %) | Champ facultatif. |
| Altitude barométrique négative finie | 5 (0,05 %) | 5 (0,05 %) | La valeur passe la validation structurelle. Son interprétation dépend de la référence verticale. |
| `on_ground=true` avec altitude géométrique renseignée | 32 (0,32 %) | 32 (0,32 %) | Cas à examiner avec le Membre 1 au regard du marqueur Readsb `alt_baro='ground'`. |

## Quarantaine Delta et scénario de rejet provoqué

| Exécution | Rejets | Après première écriture | Après seconde écriture |
|---|---:|---|---|
| Historique brut avec mapping | 0 | 0, aucune table créée | 0, aucune table créée |
| Historique enrichi avec mapping | 0 | 0, aucune table créée | 0, aucune table créée |
| Météo Replay avec dérivation de la version | 0 | 0, aucune table créée | 0, aucune table créée |
| Même échantillon météo, dérivation de la version désactivée | 10 000 (100 %) | 10 000 lignes et 10 000 clés distinctes | 10 000 lignes et 10 000 clés distinctes |

**Les 10 000 rejets ont été provoqués volontairement pour tester la quarantaine.** Le scénario réutilise les mêmes lignes météo en laissant `weather_version_id` à `NULL`, ce qui simule une étape de mapping omise. Le seul motif est **`weather_version_id:null`**, avec **0 valide, 10 000 rejets et 0 avertissement**. L’invariant est **10 000 = 0 + 10 000**. Ce résultat est exclu du bilan des 30 000 observations mappées et des anomalies relevées dans les fichiers.

| Exemple de rejet du scénario sans dérivation | Cellule | Heure UTC | Modèle | Motif |
|---|---|---|---|---|
| Ligne 15 | `32:-6` | 2017-01-01 14:00 | `era5` | `weather_version_id:null` |
| Ligne 17 | `32:-6` | 2017-01-01 16:00 | `era5` | `weather_version_id:null` |

La relecture Delta a confirmé la stabilité du nombre de clés et la restitution du JSON source pour le premier rejet. La table temporaire a été supprimée à la fin du script.

## Tests et recommandations

La suite existante donne **18 passed en 40,08 s**. Les règles DQ et les contrats utilisés pendant la validation sont inchangés.

La vérification avant commit, avec un doublon technique ajouté au test de quarantaine, donne **18 passed en 41,52 s**. Le doublon est éliminé dès la première écriture et la relance conserve les mêmes clés, même avec un autre instant d’ingestion.

### Limites de la validation

- Les résultats couvrent un échantillon historique traité en batch. Ils ne mesurent ni la qualité du flux Live ni l’unicité des clés métier sur la population entière.
- Le reporting compte les lignes évaluées et les motifs par ligne. La quarantaine compte les occurrences techniques distinctes à l’intérieur d’un même contexte et espace de noms. Un même rejet répété dans le lot peut donc augmenter le compteur de rejets sans ajouter de ligne Delta.
- Le SHA-256 de quarantaine dépend du contexte, de l’espace de noms et des coordonnées Kafka ou de l’identifiant de fichier fourni. Pour un fichier, le chemin et le numéro de ligne restent reproductibles tant que le fichier est immuable. L’identifiant métier et l’heure d’ingestion sont exclus de cette clé.
- Une identité technique répétée doit désigner la même occurrence. Si plusieurs variantes d’une même identité arrivent dans un lot, la déduplication conserve une ligne sans ordre de préférence garanti. Une fois archivée, la version conservée n’est pas mise à jour par une relance.
- Les versions météo sont dérivées pour cet essai. La sélection opérationnelle d’une version et la gestion des arrivées tardives restent à valider.

Les [décisions à confirmer avec le Membre 1](data_contracts.md#décisions-à-valider-avec-le-membre-1) couvrent le routage et les clés Kafka, la provenance disponible en Live, les conventions OpenSky, les unités et références météo, ainsi que la sélection de version et la tolérance d’altitude.

### Recommandations

1. Dériver la version météo avant la validation de la cible et figer des exemples de référence du hash canonique avant son intégration. La dérivation de version de cet essai est locale au script.
2. Suivre séparément le taux de rejet et les indicateurs de couverture de surface, de disponibilité à 250 hPa et de correspondance altitude. Les 144 avertissements mesurent une disponibilité partielle de météo sur des positions structurellement valides.
3. Confirmer avec le Membre 1 les références verticales, les unités météo encore incertaines et la sémantique des positions au sol avec altitude géométrique avant de fixer des seuils bloquants.
4. Compléter la validation avant une mise en production par les cas non couverts par cet échantillon, notamment le flux Live et la validation des clés sur la population entière.
