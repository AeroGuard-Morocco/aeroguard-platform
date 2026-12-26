# RAPPORT D'AVANCEMENT ET DE FINALISATION - AeroGuard Morocco

**Date :** 24 decembre 2026  
**Equipe :** M1 / M2 / M3 - a completer  
**Perimetre :** zone pilote lat. 32-36 N, lon. -9 a -5 W  
**Statut :** code restructure et livre ; services distribues a integrer et valider

## 1. Problématique métier

Comment collecter, traiter, enrichir et valoriser des echantillons d'observations
ADS-B et des donnees meteo pour explorer le trafic aerien au Maroc, identifier
des comportements atypiques et estimer l'evolution a court terme des parametres
de vol ? La plateforme est un prototype de recherche et **non** un dispositif
de securite aerienne.

## 2. Etat existant observe dans l'archive du 24/12/2026

| Axe | Dans le ZIP utilisateur | Suite realisee dans cette livraison |
|---|---|---|
| Acquisition historique | Scripts present | Preserve, sans appel API CI |
| Meteo historique | Scripts present | Preserve |
| Python enrichment | Script present | Conserve comme reference |
| Bronze/Silver initial | Delta Lake dans source | Chaine alternative Spark/Iceberg ajoutee |
| Gold | Non present | Tables KPI et features via Spark/Iceberg ajoutees |
| ML historique | Modeles / rapports presents | Pipelines entrainement et holdout Gold ajoutes |
| Kafka / replay | Code present | Producteurs replay et validation des topics integres |
| Flink | Non present | Job PyFlink et scoring ajoutes |
| MongoDB | Docker present | Sink et tableaux de bord relie aux collections |
| Airflow | Pas de DAG fonctionnel | 3 DAGs ajoutes |
| GitHub Actions | Aucun workflow | CI, publication GHCR, deploy VPS manuel ajoutes |
| Demonstration en ligne | Non disponible | Mode synthetique containerise pret a tester |

Les trois fichiers historiques `data/...jsonl` sont des *pointeurs Git LFS*
dans l'archive ; ils ne prouvent pas que le warehouse a ete calcule avec les
vraies donnees. Recuperer `git lfs pull` sur le clone autorise.

## 3. Architecture cible

```text
ADS-B archives ---\
                 Spark -> Iceberg Bronze -> Iceberg Silver -> Iceberg Gold
Open-Meteo API --/      (normalisation + jointure)   (KPI + ML features)
                                                      |
                                                      v
                                               ML A/B + holdout

OpenSky ou replay -> Kafka vols ---\
                                   Flink et etat -> Kafka scored -> MongoDB
Open-Meteo live -> Kafka meteo --/                             |
                                                               v
                                                        Streamlit

Airflow -> batch 12 etapes / supervision services / rejeu borne
GitHub Actions -> tests et image GHCR -> VPS Docker demo visuelle
```

## 4. Taches finales et responsables

**M1 - Data Engineering & DevOps** : valider les autorisations API, monter
Kafka, executer un rejeu borne, valider CI sur PR, publier l'image GHCR,
securiser le VPS, superviser Airflow et fournir les logs d'integration.

**M2 - Big Data** : installer Iceberg/Spark, obtenir une execution reussie des
quality gates, inspecter les tables Bronze/Silver/Gold, soumettre Flink,
confirmer la jointure meteo par heure/cellule, valider le sink idempotent Mongo.

**M3 - Machine Learning / BI** : verifier les features Gold, les splits
chronologiques, comparer les baselines et variantes A/B, verifier le manifest
de modeles, montrer les KPI et les deux cartes (replay/direct) dans Streamlit.

## 5. Preuves a ajouter au rapport final

| Preuve attendue | Comment produire |
|---|---|
| GitHub Actions CI verte | Capture Actions / job `CI - AeroGuard tests et conteneur demo` |
| Publication image | GHCR Packages avec tag de commit |
| Demo visuelle | Capture Streamlit mode `demo`, bannière SYNTHETIQUE visible |
| Airflow batch vert | Graph des 12 tâches + dates des runs |
| Bronze Iceberg | Nombre de lignes et schema `ag.bronze.*` |
| Silver Iceberg | Taux meteo, doublons, taux rejets, conservation des vols |
| Gold Iceberg | Tableau KPI et nombre de lignes ML |
| Modeles | Rapport train/holdout, comparaisons A/B vs baseline |
| Flink en service | Flink REST Jobs RUNNING avec date |
| MongoDB | Counts `positions_current`, `alerts`, `predictions` |
| Tableau reel | Carte live ou replay clairement identifiee |
| Observabilite | Logs d'erreur/reprise, healthcheck Streamlit, CI |

Ne pas annoncer ces preuves comme acquises avant execution reelle.

## 6. Planning de finalisation recommande

1. **Jour 1 :** merger les fichiers sur une branche PR, CI verte, lancer la demo Docker locale.
2. **Jour 2 :** publier l'image sur GHCR, ouvrir les secrets, deployer demo sur VPS.
3. **Jours 3-4 :** lancer Airflow + Iceberg en mode synthetique, corriger integration.
4. **Jours 5-6 :** `git lfs pull`, Spark sur vrais fichiers, controler KPI et features.
5. **Jours 7-8 :** entrainement/evaluation ML reel, Mongo Sink, Flink & Kafka.
6. **Jour 9 :** scenario de rejeu integral, comparaison modele A/B, log d'alertes.
7. **Jour 10 :** soutenance, captures, tests de reprise, risques, limites et annexes.

## 7. Limitations et risques

- Les echantillons ADS-B ne representent pas tous les jours entre 2017 et 2026.
- Des donnees meteo en altitude manquent avant 2021 avec la source actuelle.
- Grille 1 degre et correspondance horaire : approximation, sans causalite prouvee.
- Un modele non supervise n'est pas une verite terrain d'incidents.
- Le CI n'a pas acces aux donnees Git LFS et ne peut certifier les vrais resultats.
- GitHub Actions n'est pas un hebergement permanent.
- Le catalogue Hadoop Iceberg local ne convient pas a plusieurs redacteurs
  concurrents ; preferer un catalogue REST lorsque le prototype grandit.
- Les bundles Joblib ne doivent etre charges que depuis les artefacts fiabilises.

## 8. Conclusion a adapter apres validation

Le projet rassemble une architecture de traitement historique et temps reel,
avec enrichissement meteorologique et experimentations Machine Learning.
Le code CI/CD et la demonstration visuelle synthetique sont prets pour une
validation par l'equipe. La conclusion finale devra integrer uniquement les
chiffres mesures et les preuves obtenues pendant l'execution de Spark,
Iceberg, Flink, Kafka, MongoDB et Airflow sur l'infrastructure prevue.
