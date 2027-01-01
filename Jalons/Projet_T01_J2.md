# Rapport de jalon J2 — T01 · AeroGuard Morocco — Younes KHOUYA, Abderrahim LAGHZAOUI, Mohamed Oussama RAFIQ

- État : orange
- Date : 31/12/2026 20:47:40

Libellés : R1 sujet, R2 dépôt, R3 tableau, R4 membres, R5 Definition of Done, R6 tag, R7 mesures, R8 fait, R9 prévu, R10 blocages, R11-R14 contributions, R15 risques, R16 IA, R17 question

**R1** : Sujet proposé par l'équipe

**R2** : https://github.com/AeroGuard-Morocco/aeroguard-platform

**R3** : https://github.com/orgs/AeroGuard-Morocco/projects/5/views/4?visibleFields=%5B%22Title%22%2C%22Assignees%22%2C%22Status%22%2C456305800%2C456305813%2C456305834%2C456312523%5D

**R4** : Younes KHOUYA | BI&A | Ingénieur lakehouse (Delta) | @youneskhouya ; Abderrahim LAGHZAOUI | BI&A | Ingénieur streaming (Kafka, Spark) | @LGHABD ; Mohamed Oussama RAFIQ | BI&A | Ingénieur ML | @Vuvoxo

**R5** : 4/4 : Historique ingéré en Bronze ; Couche Silver avec règles de qualité ; Schémas documentés dans le dépôt ; Tag J2 poussé

**R6** : J2 — à créer sur le commit correspondant réellement à la livraison J2.

**R7** : Observations historiques ingérées : [nombre réel à compléter].

Nombre de lignes Bronze : [à mesurer].

Nombre de lignes Silver valides : [à mesurer].

Taux de rejet qualité : [à calculer] %.

Sources : données ADS-B historiques et Open-Meteo.

Méthode : comptage des lignes dans les tables Iceberg Bronze/Silver, analyse des rejets et exécution des contrôles qualité du pipeline.

**R8** : Mise en place des scripts de collecte et de normalisation des données aériennes historiques. Intégration des observations météorologiques, conception des couches Bronze et Silver, définition des schémas et des premières règles de qualité. Préparation de l'enrichissement spatio-temporel.

**R9** : Finaliser les tables Gold, calculer les KPI du trafic, construire les variables destinées aux modèles ML et vérifier la cohérence des agrégations.

**R10** : Volumes historiques importants et gestion des données via Git LFS. Vérification nécessaire de la couverture météo et des valeurs manquantes avant l'exploitation analytique.

**R11** : Younes KHOUYA : Développement et intégration des couches Bronze/Silver, normalisation des observations, définition des transformations et contrôles qualité Spark/Iceberg. (2 h)

**R12** : Abderrahim LAGHZAOUI : Travail sur les scripts d'acquisition ADS-B, la collecte Open-Meteo, la structuration des sources et la préparation des fichiers historiques. (1.5 h)

**R13** : Mohamed Oussama RAFIQ : Analyse des champs disponibles, identification des variables pertinentes pour les modèles, vérification de la qualité des données et préparation des futurs indicateurs. (1.5 h)

**R14** : 

**R15** : Données historiques incomplètes — impact sur la représentativité — contrôler les périodes couvertes.

Météo manquante — enrichissement partiel — conserver les indicateurs de disponibilité.

Volumétrie importante — temps de traitement élevé — optimiser l'ingestion et les partitions.

**R16** : ChatGPT et Codex utilisés comme assistance à la conception, à la génération et à la correction de scripts Python/Spark, ainsi qu'à la documentation technique. Les résultats et propositions nécessitent une vérification par l'équipe.

**R17** : null
