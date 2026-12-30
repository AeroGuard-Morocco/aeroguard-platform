# AeroGuard · Test de reprise Flink sur macOS

Le 30 décembre 2026, de 20 h 54 à 21 h 09 UTC, les huit collectes OpenSky ont produit 95 positions distinctes pour 23 avions. Les 95 identifiants figurent dans le topic traité par Flink et dans l’historique MongoDB. Le redémarrage du TaskManager a augmenté la latence du deuxième lot. Aucune perte ni duplication dans l’historique n’a été observée.

## Résultats de la session de 15 minutes

| Mesure | Résultat |
|---|---:|
| Messages OpenSky publiés et retrouvés dans Kafka | 108 |
| Répétitions d’un identifiant déjà reçu | 13 |
| Positions uniques traitées et stockées | 95 |
| Positions associées à la météo de surface | 95 sur 95 |
| Cellules Open-Meteo au départ puis après 21 h UTC | 16 puis 16 |
| Prédictions enregistrées | 72 |
| Alertes enregistrées | 4 |
| Débit moyen observé | 7,2 messages par minute |
| Délai médian entre envoi Kafka et écriture MongoDB | 2,975 s |
| 95e percentile du délai | 10,056 s |
| Délai maximal | 10,136 s |

Les deux producteurs alimentent Kafka. Flink associe les positions à la météo, calcule les prédictions et publie les résultats. Le consommateur MongoDB écrit les documents par identifiant stable. Le contrôle compare les identifiants de chaque relevé aux deux topics de vols et à l’historique. Il rapproche aussi les collections d’alertes et de prédictions des champs de l’historique.

La mesure commence juste avant le premier envoi du lot et se termine au champ `written_at` défini par le consommateur avant l’écriture. Elle exclut le délai de collecte OpenSky et le rafraîchissement de l’interface. Le débit reflète les relevés espacés de deux minutes. La capacité maximale reste à mesurer.

## Redémarrage contrôlé

À 20 h 56 min 26 s UTC, le test a redémarré le seul TaskManager Docker du cluster local. Le deuxième lot a été envoyé à 20 h 56 min 33 s. Flink a restauré le checkpoint 15 à 20 h 56 min 36 s. Toutes les tâches du même job étaient de nouveau actives après 13,2 s, puis le checkpoint 16 a été validé.

| Lot | Délai médian |
|---|---:|
| Avant le redémarrage | 3,096 s |
| Pendant la reprise | 10,053 s |
| Relevé suivant | 2,226 s |

Au dernier contrôle, Flink comptait 28 checkpoints terminés depuis le lancement du job, une restauration et aucun échec de checkpoint. Les dix derniers checkpoints avaient une durée médiane de 18 ms. Ces observations couvrent un redémarrage contrôlé du TaskManager avec Kafka, MongoDB et le JobManager disponibles.

## Ressources et interface

Sur 15 relevés Docker espacés d’environ une minute, la somme des six conteneurs avait une médiane de 3,54 Gio de mémoire et 10,01 % de CPU selon Docker. Les maxima échantillonnés étaient de 3,71 Gio et 13,28 %. Les pointes entre deux mesures peuvent échapper à cet échantillonnage.

À 21 h 09 min 42 s UTC, la fenêtre de dix minutes de Streamlit contenait 16 avions, 59 observations, 52 prédictions et 3 alertes. Les 16 positions courantes ont été retrouvées dans Kafka et MongoDB avec la météo. Les indicateurs concordaient. Le contrôle ML a vérifié la présence des prédictions à 60 secondes et la version des modèles. La précision prédictive nécessite une évaluation distincte.

## Reproduction

Voir le [guide macOS](../docs/DEMARRAGE_APPLICATION.md#tester-le-streaming-réel-sous-macos). Les preuves locales sont conservées dans `data/live_runs/1798664060/` hors du suivi Git. Les fichiers `audit.json`, `recovery.json` et `live_e2e.json` décrivent respectivement les huit lots, la reprise et le contrôle final. Les relevés de ressources et de checkpoints ont été collectés séparément avec Docker Stats et l’API REST Flink.
