# Rapport de jalon J6 — T01 · AeroGuard Morocco — Younes KHOUYA, Abderrahim LAGHZAOUI, Mohamed Oussama RAFIQ

- État : vert
- Date : 31/12/2026 21:01:06

Libellés : R1 sujet, R2 dépôt, R3 tableau, R4 membres, R5 Definition of Done, R6 tag, R7 mesures, R8 fait, R9 prévu, R10 blocages, R11-R14 contributions, R15 risques, R16 IA, R17 question

**R1** : Sujet proposé par l'équipe

**R2** : https://github.com/AeroGuard-Morocco/aeroguard-platform

**R3** : https://github.com/orgs/AeroGuard-Morocco/projects/5/views/4?visibleFields=%5B%22Title%22%2C%22Assignees%22%2C%22Status%22%2C456305800%2C456305813%2C456305834%2C456312523%5D

**R4** : Younes KHOUYA | BI&A | Ingénieur lakehouse (Delta) | @youneskhouya ; Abderrahim LAGHZAOUI | BI&A | Ingénieur streaming (Kafka, Spark) | @LGHABD ; Mohamed Oussama RAFIQ | BI&A | Ingénieur ML | @Vuvoxo

**R5** : 5/5 : Pipeline de bout en bout démontrable ; Tableau de bord ; Rapport IEEE rédigé ; Vidéo de 5 minutes ; README d'installation à jour

**R6** : depolyement

**R7** : Nouvelle version professionnelle : commit local c3a39c2a, contenant 73 fichiers modifiés, d'après le journal Git transmis.

Environnement local : exécution Docker et contrôles techniques partiels réalisés.

Accès OpenSky depuis EC2 : difficulté signalée, résolution non encore démontrée.

Fournisseur alternatif étudié : adsb.lol.

Tests unitaires du connecteur alternatif : 5 réussis sur les données de test du patch.

Positions live récentes reçues depuis EC2 : [à mesurer].

Test complet API → Kafka → Flink → MongoDB → Streamlit : non confirmé.

Publication du tag J6 : à vérifier.

**R8** : Préparation du déploiement AWS EC2 et de l'automatisation GitHub Actions. Développement d'une version professionnelle du dashboard et amélioration des scripts de supervision et de test. Identification de difficultés d'accès à l'API OpenSky depuis EC2 et préparation d'un connecteur alternatif ADS-B gratuit.

**R9** : Intégrer et tester la source adsb.lol sur EC2, vérifier les résultats réels dans Kafka et MongoDB, valider les prédictions Flink/ML, sécuriser l'accès au dashboard et confirmer l'automatisation des futures mises à jour GitHub.

**R10** : Accès à l'API OpenSky depuis l'infrastructure AWS et absence de preuve complète du streaming live sur EC2. Les vérifications réseau, les quotas et les conditions d'utilisation de l'API alternative sont nécessaires.

**R11** : Younes KHOUYA : Préparation du déploiement AWS EC2, configuration des sources live, adaptation de la collecte ADS-B et organisation de l'automatisation GitHub Actions. (2 h)

**R12** : Abderrahim LAGHZAOUI : Intégration des composants Kafka/Flink/MongoDB sur l'infrastructure de déploiement, tests de streaming et vérification de la cohérence des données et des traitements. (1.5 h)

**R13** : Mohamed Oussama RAFIQ : Finalisation du dashboard professionnel, amélioration des visualisations des prédictions et des anomalies et participation aux tests de l'application déployée. (1.5 h)

**R14** : 

**R15** : null

**R16** : ChatGPT et Codex utilisés comme assistance à la conception, à la génération et à la correction de scripts Python/Spark, ainsi qu'à la documentation technique. Les résultats et propositions nécessitent une vérification par l'équipe.

**R17** : null
