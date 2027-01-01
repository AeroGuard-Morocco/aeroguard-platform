# Rapport de jalon J3 — T01 · AeroGuard Morocco — Younes KHOUYA, Abderrahim LAGHZAOUI, Mohamed Oussama RAFIQ

- État : orange
- Date : 31/12/2026 20:51:10

Libellés : R1 sujet, R2 dépôt, R3 tableau, R4 membres, R5 Definition of Done, R6 tag, R7 mesures, R8 fait, R9 prévu, R10 blocages, R11-R14 contributions, R15 risques, R16 IA, R17 question

**R1** : Sujet proposé par l'équipe

**R2** : https://github.com/AeroGuard-Morocco/aeroguard-platform

**R3** : https://github.com/orgs/AeroGuard-Morocco/projects/5/views/4?visibleFields=%5B%22Title%22%2C%22Assignees%22%2C%22Status%22%2C456305800%2C456305813%2C456305834%2C456312523%5D

**R4** : Younes KHOUYA | BI&A | Ingénieur lakehouse (Delta) | @youneskhouya ; Abderrahim LAGHZAOUI | BI&A | Ingénieur streaming (Kafka, Spark) | @LGHABD ; Mohamed Oussama RAFIQ | BI&A | Ingénieur ML | @Vuvoxo

**R5** : 4/4 : Producteur branché sur la source en direct ; Simulateur de rejeu fonctionnel ; Format des messages documenté (document d'interface) ; Topics créés (partitions, clé justifiées)

**R6** : J3 — à associer au commit réellement livré pour J3.

**R7** : interrogations des tables ag.gold.*, comparaison des volumes Silver/Gold et rapports de validation du pipeline.

**R8** : Développement de la couche Gold pour les analyses du trafic aérien, les agrégations temporelles et géographiques et la préparation des données d'entraînement. Mise en place des indicateurs de couverture météorologique et de variables de trajectoire.

**R9** : Finaliser le pipeline streaming Kafka/Flink, intégrer les événements météo, assurer la persistance MongoDB et valider un scénario de rejeu historique.

**R10** : null

**R11** : Younes KHOUYA : Développement des transformations Gold, des indicateurs de trafic, des contrôles de cohérence et des variables techniques utilisées par le Machine Learning. (2 h)

**R12** : Abderrahim LAGHZAOUI : Préparation des jeux de données historiques, amélioration de leur disponibilité pour les traitements batch et participation à l'organisation de l'exécution. (1.5 h)

**R13** : Mohamed Oussama RAFIQ : Conception des modèles de prédiction et de détection d'anomalies, sélection des variables et préparation de la stratégie d'évaluation chronologique. (1.5 h)

**R14** : 

**R15** : Jointures météorologiques incomplètes — couverture réduite — mesurer séparément les correspondances de surface et d'altitude.
Fuite temporelle ML — résultats artificiellement optimistes — utiliser une séparation chronologique.
Coût de traitement Spark — exécution lente — optimiser les lectures et transformations.

**R16** : ChatGPT et Codex utilisés comme assistance à la conception, à la génération et à la correction de scripts Python/Spark, ainsi qu'à la documentation technique. Les résultats et propositions nécessitent une vérification par l'équipe.

**R17** : null
