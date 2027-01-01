# Rapport de jalon J4 — T01 · AeroGuard Morocco — Younes KHOUYA, Abderrahim LAGHZAOUI, Mohamed Oussama RAFIQ

- État : orange
- Date : 31/12/2026 20:54:28

Libellés : R1 sujet, R2 dépôt, R3 tableau, R4 membres, R5 Definition of Done, R6 tag, R7 mesures, R8 fait, R9 prévu, R10 blocages, R11-R14 contributions, R15 risques, R16 IA, R17 question

**R1** : Sujet proposé par l'équipe

**R2** : https://github.com/AeroGuard-Morocco/aeroguard-platform

**R3** : https://github.com/orgs/AeroGuard-Morocco/projects/5/views/4?visibleFields=%5B%22Title%22%2C%22Assignees%22%2C%22Status%22%2C456305800%2C456305813%2C456305834%2C456312523%5D

**R4** : Younes KHOUYA | BI&A | Ingénieur lakehouse (Delta) | @youneskhouya ; Abderrahim LAGHZAOUI | BI&A | Ingénieur streaming (Kafka, Spark) | @LGHABD ; Mohamed Oussama RAFIQ | BI&A | Ingénieur ML | @Vuvoxo

**R5** : 4/4 : Job Spark Structured Streaming en marche ; Règles d'alerte implémentées ; Alertes écrites dans MongoDB ; Écriture idempotente (rejeu sans doublon)

**R6** : J4 — publication à vérifier sur le commit du jalon.

**R7** : Un contrôle technique effectué le 28 décembre 2026 avec scripts.stream_health indiquait :
Kafka accessible, sans topic manquant.
MongoDB accessible.
1 job AeroGuard actif dans Flink.
47 documents dans positions_current.
148 documents dans positions_history.
12 documents dans alerts.
98 documents dans predictions.
Contrôle global : passed = true.
Ces résultats sont des mesures locales observées ultérieurement. Ils ne prouvent pas, à eux seuls, que toutes les données proviennent d'une API aérienne en direct ni qu'elles étaient disponibles à la date effective de J4.

**R8** : Intégration d'Apache Kafka, développement du pipeline Flink de traitement des positions aériennes, enrichissement météo, détection de comportements atypiques et stockage des résultats dans MongoDB. Mise en place d'un mécanisme de rejeu et de premiers contrôles techniques.

**R9** : Renforcer l'orchestration Airflow, exploiter les modèles ML dans le streaming et développer une interface Streamlit intégrant les KPI, les alertes et les prédictions.

**R10** : null

**R11** : Younes KHOUYA : Développement et intégration du traitement Flink, des contrats de messages, des transformations streaming et du stockage MongoDB. Vérification des services distribués. (2 h)

**R12** : Abderrahim LAGHZAOUI : Intégration des producteurs Kafka, préparation des données de rejeu et organisation des flux provenant des sources aériennes et météorologiques. (1.5 h)

**R13** : Mohamed Oussama RAFIQ : Intégration des fonctions de scoring et de détection d'anomalies, préparation des structures de résultats pour le dashboard et validation des champs nécessaires aux prédictions. (1.5 h)

**R14** : 

**R15** : null

**R16** : ChatGPT et Codex utilisés comme assistance à la conception, à la génération et à la correction de scripts Python/Spark, ainsi qu'à la documentation technique. Les résultats et propositions nécessitent une vérification par l'équipe.

**R17** : null
