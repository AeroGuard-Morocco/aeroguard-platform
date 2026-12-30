# AeroGuard sur EC2 Ubuntu

Utiliser le clone existant dans ~/aeroguard-platform et conserver le nom du projet Compose, .env, les volumes et les modèles locaux. Installer Docker Engine avec Compose v2, Git LFS, Python 3 et curl. Réserver une IP de sortie au collecteur ou coordonner tous les clients qui la partagent. Un seul producteur par IP. Garder 9092, 27018, 8080, 8081 et 8501 privés, limiter SSH et vérifier les clés hôtes hors bande. Activer le chiffrement des volumes et vérifier sauvegardes, droits et restauration avant mise en service.

## Préparation

Après fusion, vérifier que main est propre et que le commit est celui validé par la CI. Ne pas changer de projet Compose sur un hôte existant. Les six modèles de confiance et model_bundle.json dans ml/models ne sont pas livrés par Git. Conserver leur provenance et vérifier leur empreinte indépendamment.

```bash
cd ~/aeroguard-platform
git status --short
git pull --ff-only origin main
git lfs ls-files
test -f .env || (umask 077 && cp .env.example .env)
dc() {
  docker compose -f docker-compose.yml -f docker-compose.adsblol.yml \
    --profile streaming --profile live --profile dashboard --profile airflow "$@"
}
dc config -q
dc ps -a
docker volume ls
```

Pour une pile déjà active avec un seul job AeroGuard, utiliser uniquement la procédure de mise à jour ci-dessous. Pour une première installation sans job ni état à restaurer, exécuter dans la même session Bash les commandes suivantes.

```bash
dc build flight-producer dashboard flink-jobmanager airflow
dc run --rm --no-deps airflow python -c 'from streaming.scoring_core import ModelBundle; assert len(ModelBundle("ml/models").models)==6'
dc up -d --no-recreate kafka mongodb flink-jobmanager flink-taskmanager
dc run --rm --no-deps mongo-sink python -m scripts.create_topics
dc up -d mongo-sink weather-producer dashboard
dc exec -T flink-jobmanager flink run -d -py /opt/flink/usrlib/streaming/flink_job.py
dc up -d flight-producer
dc logs --tail 30 flight-producer weather-producer mongo-sink
```

Après deux collectes ou plus, vérifier les résultats et les horodatages. Depuis le poste client, ouvrir un tunnel avec `ssh -L 8501:127.0.0.1:8501 ubuntu@HOTE_EC2`, puis consulter http://localhost:8501.

```bash
dc run --rm --no-deps --user "$(id -u):0" -e FLIGHT_PROVIDER=adsb.lol airflow python -m scripts.verify_live_e2e --report reports/ec2_live_e2e.json
cat reports/ec2_live_e2e.json
```

Le résultat du transport et le champ ml sont distincts. Exiger PASS pour les deux avant toute annonce de disponibilité des prédictions. Vérifier les correspondances météo de surface et d'altitude, les règles et les alertes stockées. Une absence d'alerte est possible. Les modèles gardent un horizon de 60 s. Deux points adsb.lol du même avion à 300 s maximum permettent les dérivées. Au-delà ou au changement de source, elles restent absentes. Mesurer la précision sur des cibles indépendantes à 60 s avant validation statistique.

## Mises à jour

Sur une pile dédiée avec un job actif, lancer après validation et sauvegarde `bash scripts/deploy_adsblol.sh "$(git rev-parse HEAD)"`. La procédure interrompt brièvement le job avec un savepoint, journalisé dans ~/savepoint-ID.log. Si la reprise échoue, vérifier les jobs dans Flink et conserver ce fichier. Sur la version compatible, en absence de job actif, reprendre avec `dc exec -T flink-jobmanager flink run -d -s "$SAVEPOINT" -py /opt/flink/usrlib/streaming/flink_job.py` après avoir renseigné SAVEPOINT avec l'URI du journal. Ne pas démarrer un second job.

Pour automatiser après accord, protéger main par revue et CI obligatoire. Créer l'environnement GitHub ec2-live avec EC2_HOST, EC2_USER, EC2_SSH_KEY et EC2_KNOWN_HOSTS. Autoriser le runner à joindre SSH via un accès contrôlé et fournir au clone EC2 un accès Git en lecture. Régler la variable de dépôt EC2_LIVE_ENABLED à true seulement après recette de la reprise. Le job attend les quatre validations CI sur push main. Après reprise, il exige un flux récent et une prédiction vérifiée. Après 15 contrôles infructueux, il signale un échec sans supprimer les données ni annuler automatiquement la mise à jour. Le désactiver en retirant la variable. Les déploiements manuels historiques restent distincts.

## Sources et conformité

La surcharge Compose force adsb.lol. Pour OpenSky, utiliser uniquement docker-compose.yml, définir FLIGHT_PROVIDER=opensky et les identifiants dans .env puis relancer le même service flight-producer. Le script live_session reste un outil OpenSky. Ne jamais publier .env.

[API adsb.lol](https://www.adsb.lol/docs/open-data/api) sans clé, 500 appels par jour et par IP. À 240 s, au plus 360 appels par 24 h pour cette instance. Le volume adsblol_quota conserve le délai entre redémarrages. Il ne coordonne pas les autres machines sous NAT. Le collecteur utilise le rectangle historique 32–36 N, 9–5 O. Les positions sont datées avec now moins seen_pos. La fenêtre LIVE vaut 600 s par défaut.

Données aériennes © contributeurs [adsb.lol](https://www.adsb.lol/), sous [ODbL 1.0](https://opendatacommons.org/licenses/odbl/1-0/). Reprendre la mention et les notices dans les publications et exports concernés. En cas d'usage public d'une base dérivée ou de ses productions, proposer la base dérivée ou les modifications selon les modalités ODbL, conserver l'accès ouvert et vérifier la compatibilité des autres licences. Documenter filtres, conversions et enrichissements. Météo fournie par [Open-Meteo](https://open-meteo.com/), conditions distinctes. Usage analytique uniquement.
