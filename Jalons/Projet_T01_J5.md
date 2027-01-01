# Rapport de jalon J5 — T01 · AeroGuard Morocco — Younes KHOUYA, Abderrahim LAGHZAOUI, Mohamed Oussama RAFIQ

- État : orange
- Date : 31/12/2026 20:56:53

Libellés : R1 sujet, R2 dépôt, R3 tableau, R4 membres, R5 Definition of Done, R6 tag, R7 mesures, R8 fait, R9 prévu, R10 blocages, R11-R14 contributions, R15 risques, R16 IA, R17 question

**R1** : Sujet proposé par l'équipe

**R2** : https://github.com/AeroGuard-Morocco/aeroguard-platform

**R3** : https://github.com/orgs/AeroGuard-Morocco/projects/5/views/4?visibleFields=%5B%22Title%22%2C%22Assignees%22%2C%22Status%22%2C456305800%2C456305813%2C456305834%2C456312523%5D

**R4** : Younes KHOUYA | BI&A | Ingénieur lakehouse (Delta) | @youneskhouya ; Abderrahim LAGHZAOUI | BI&A | Ingénieur streaming (Kafka, Spark) | @LGHABD ; Mohamed Oussama RAFIQ | BI&A | Ingénieur ML | @Vuvoxo

**R5** : 4/4 : DAG Airflow de collecte ; Contrôles de qualité dans le DAG ; Reprise après échec testée ; Modèle ML entraîné et évalué

**R6** : j5

**R7** : Modèles développés : deux variantes Isolation Forest et deux variantes Random Forest.
DAG batch : 12 étapes prévues dans l'orchestration.
Tests Python du périmètre CI précédemment audité : 20 réussis sur 20.
Démarrage local du dashboard Docker : confirmé dans les journaux transmis.
MAE, RMSE et R² sur données réelles : [valeurs à relever dans le rapport ML validé].
Nombre de prédictions live réellement validées 
Les tests Python réussis ne constituent pas une preuve suffisante de fonctionnement complet des services distribués.

**R8** : Développement des procédures d'entraînement, d'évaluation et de validation des modèles ML. Mise en place des DAGs Airflow et des contrôles du pipeline. Amélioration du dashboard Streamlit avec une carte interactive, des indicateurs, une page anomalies, une page prédictions et des informations de supervision.

**R9** : Déployer AeroGuard sur AWS EC2, automatiser les mises à jour par GitHub Actions, assurer la disponibilité de l'API aérienne et réaliser les tests de bout en bout en conditions réelles.

**R10** : null

**R11** : Younes KHOUYA : Intégration des traitements Iceberg, des contrôles qualité et des services streaming. Participation à la validation des données Gold et de leur disponibilité pour le ML. (2 h)

**R12** : Abderrahim LAGHZAOUI : Configuration et intégration de l'orchestration Airflow, gestion des dépendances entre étapes et préparation des procédures de démarrage et de supervision. (1.5 h)

**R13** : Mohamed Oussama RAFIQ : Développement et évaluation des modèles ML, mise en place des visualisations Streamlit, présentation des prédictions, KPI et événements atypiques. (1.5 h)

**R14** : 

**R15** : null

**R16** : ChatGPT et Codex utilisés comme assistance à la conception, à la génération et à la correction de scripts Python/Spark, ainsi qu'à la documentation technique. Les résultats et propositions nécessitent une vérification par l'équipe.

**R17** : null
