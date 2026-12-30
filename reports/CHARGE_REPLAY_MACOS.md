# AeroGuard · Débit du rejeu historique sur macOS

**Cadence conseillée pour une démonstration régulière sur ce Mac : 5 positions/s.** À cette cadence, la médiane du délai augmente de 0,17 s entre le premier et le dernier tiers du lot. À 9 positions/s, elle augmente de 3,30 s. Les mesures portent sur des paliers d’une minute et ne suffisent pas à établir une capacité soutenable sur plusieurs heures.

## Cadences maintenues pendant une minute

| Cadence demandée | Positions contrôlées | Médiane du premier tiers | Médiane du dernier tiers | 95e percentile du lot | Attente finale |
|---|---:|---:|---:|---:|---:|
| 5/s | 300 | 4,11 s | 4,28 s | 5,70 s | 4,85 s |
| 7/s | 420 | 5,51 s | 6,53 s | 7,31 s | 6,09 s |
| 9/s | 540 | 6,55 s | 9,85 s | 10,48 s | 9,22 s |

Sur les 1 290 positions, préchauffage compris, les 1 290 identifiants sont présents dans MongoDB avec la météo de surface. Les contrôles des positions courantes, alertes et prédictions n’ont relevé aucun écart. Les modèles ont produit 1 201 prédictions et 64 alertes.

## Montée en charge et rafales

| Cadence demandée | Positions | Débit effectif | 95e percentile | Attente finale |
|---|---:|---:|---:|---:|
| 3/s | 60 | 2,78/s | 3,29 s | 1,95 s |
| 10/s | 120 | 6,33/s | 7,33 s | 7,05 s |
| 30/s | 240 | 7,95/s | 22,01 s | 22,22 s |
| Première rafale | 360 | 9,98/s | 34,62 s | 36,04 s |
| Deuxième rafale | 360 | 9,20/s | 37,48 s | 39,14 s |

Les deux rafales ont atteint ensemble 9,57 positions/s sur 75,21 secondes de traitement. Le meilleur débit mesuré sur un seul lot est de 9,98 positions/s. À 30 envois/s, le producteur termine en huit secondes environ et le traitement se poursuit encore 22 secondes. Cette cadence crée donc une file d’attente.

Le contrôle inclut 1 170 positions avec le préchauffage, 1 085 prédictions et 57 alertes. Aucune position manquante, aucun écart sur les sorties. Un premier essai avait atteint 9,42 et 9,12 positions/s en rafale. Une modification du lanceur en cours d’exécution avait interrompu l’export final de l’état Flink. Le tableau utilise la répétition complète, dont les quatre tâches Flink étaient actives à la fin.

[Mesures détaillées des deux profils validés](replay_benchmark_macos.json)

## Méthode

Le 30 décembre 2026, deux profils de charge ont été exécutés avec Docker Desktop sur un Mac Intel. Chaque lancement crée une pile distincte sans ports publiés pour Kafka, Flink 1.20.6 avec un TaskManager et un parallélisme de 1, le consommateur Python et MongoDB 7. Les services live restent actifs sur la même machine. Chaque profil utilise les modèles locaux et les observations historiques du 1er janvier 2026, en ordre chronologique. Les identifiants peuvent se retrouver d’une exécution à l’autre.

Chaque exécution commence par les 384 observations météo et un préchauffage de 30 positions. Chaque palier utilise le lot suivant et attend la fin du précédent. La part des observations qui déclenchent une prédiction varie selon le lot. Aucun appel aux fournisseurs externes n’est nécessaire.

- Le débit effectif divise le nombre de positions historiques par la durée entre le début de l’envoi et la détection de la dernière ligne dans MongoDB, interrogée toutes les 100 ms.
- La latence individuelle va de l’envoi au producteur Kafka jusqu’à l’horodatage du consommateur juste avant l’écriture MongoDB. Elle exclut le rafraîchissement de Streamlit.
- L’attente finale mesure le temps écoulé après l’acquittement du dernier envoi Kafka jusqu’à la détection du lot complet.
- Les contrôles comparent les identifiants, les horodatages et les avions, vérifient les positions courantes et rapprochent alertes et prédictions de l’historique. Ils vérifient aussi la disponibilité des modèles.

[Commandes de reproduction](../docs/DEMARRAGE_APPLICATION.md#mesurer-le-débit-du-rejeu-historique) · [Test de reprise en conditions réelles](VALIDATION_STREAMING_MACOS.md)
