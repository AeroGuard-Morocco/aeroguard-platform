# AeroGuard Morocco - Guide CI/CD et deploiement (24/12/2026)

> **Distinction fondamentale :** GitHub Actions execute les tests et construit/publie
> les images ; il ne fournit PAS un serveur permanent pour Kafka, Airflow, Flink,
> Iceberg ou Streamlit. Une machine Docker (poste local ou VPS) reste necessaire.
>
> **Ethique / securite :** ce produit est un prototype de recherche, non une
> application certifiee de controle du trafic aerien. Le mode demo presente
> exclusivement des evenements synthetiques, jamais des vols reels.

## 1. Ce que contient le depot

- Pipeline batch Spark 3.5 / Iceberg Bronze -> Silver -> Gold ; l'enrichissement
  aeroport/météo est recalcule par Spark au stade Silver.
- Trois DAGs Airflow : batch (12 etapes), healthcheck streaming, rejeu borne.
- Modeles Isolation Forest (A sans meteo/B avec meteo), Random Forest A/B,
  separation chronologique et evaluation sur periode tenue a l'ecart.
- Streaming : producteurs Python OpenSky/Open-Meteo -> Kafka -> PyFlink
  (jointure + variables + regles + inferencing) -> Kafka Scored -> MongoDB.
- Tableau Streamlit : carte live/replay, alertes, predictions et KPI Gold.
- CI `ci.yml` : sans Git LFS (tests unitaires, YAML, compilation, et test
  d'integration Docker demo : Mongo/seed/Streamlit + HTTP + nombre d'avions).
- Publication `publish-ghcr.yml` : construit l'image de dashboard et la publie
  dans GitHub Container Registry (GHCR) avec tags `latest` et SHA de commit.
- Deploiement `deploy-demo.yml` : **manuel**, par SSH sur un VPS, demo synthetique
  Streamlit + MongoDB, avec controle HTTP de disponibilite.

## 2. Prerequis

- Clone Git du depot : https://github.com/AeroGuard-Morocco/aeroguard-platform
- Docker Desktop + WSL2 (Windows) ou Docker Engine + plugin Compose (Linux).
- Pour la chaine scientifique complete : au moins 16 Go de RAM libres, Java 17
  sur l'hote si Spark execute hors conteneur, espace disque pour Iceberg et données.
- Pour le mode demonstration visuelle : Docker avec ~2 Go de RAM disponibles.
- Python 3.11 sur les postes de developpement.
- Identifiants OpenSky uniquement pour la collecte live autorisee ; respecter
  droits/quotas de redistributions de chaque fournisseur.

## 3. Premier resultat visible : demo SYNTHETIQUE locale en 3 commandes

Dans PowerShell, a la racine du projet :

```powershell
cd D:\aeroguard-platform
# Une fois le code de cette livraison copie dans votre clone :
docker compose -f docker-compose.demo.yml up -d --build
# Ouvrir : http://localhost:8501
# Arreter ensuite :
docker compose -f docker-compose.demo.yml down
```

Le service `demo-seed` publie des exemples fictifs dans la base distincte
`aeroguard_demo`. Le workflow CI contient un test Docker d'integration
(MongoDB -> seeding -> Streamlit) et verifie un nombre de positions > 20.
Ce test sera execute sur les runners GitHub apres le premier push ; il n'a pas
pu etre lance localement dans cet environnement sans Docker. Streamlit propose le mode `demo`, avec une bannière visible.
Ce chemin valide **Docker + MongoDB + Streamlit + carte et tableaux**, et NE
valide PAS Spark, Flink, Kafka, Airflow ou les modeles entraines.

Controle de disponibilite :

```powershell
Invoke-WebRequest http://localhost:8501/_stcore/health

docker compose -f docker-compose.demo.yml ps

docker compose -f docker-compose.demo.yml logs demo-seed
python -m scripts.smoke_demo
```

## 4. Tester le code avant de publier

Dans un environnement Python 3.11 disposant de pytest, pandas, scikit-learn,
joblib, PyYAML :

```powershell
python -m scripts.check_ci_contract
python -m pytest -q tests/test_iceberg_new_pipeline.py tests/test_pipeline_orchestration.py tests/test_demo_fixtures.py
```

Les anciennes suites `tests/test_silver.py` et `tests/test_anomalies.py` utilisent
Delta Lake. Elles sont conservees comme reference historique ; elles exigent
leur environnement Spark/Delta distinct et ne font PAS partie du CI Iceberg.

## 5. Publication du code sur GitHub : branche de travail et Pull Request

Ne pas modifier directement `main` si les trois membres travaillent dessus.

```powershell
git checkout -b feat/ci-cd-deploiement
git status
git add .github docker-compose.demo.yml docker-compose.yml dashboard demo docs scripts tests requirements-dashboard.txt .dockerignore README.md
git commit -m "feat: CI/CD GHCR et demo Docker AeroGuard"
git push -u origin feat/ci-cd-deploiement
```

Ouvrir une Pull Request vers `main`, laisser le workflow **CI - AeroGuard tests
et conteneur demo** terminer, faire relire, fusionner quand il est vert.

**Attention aux 5.2 Go Git LFS** : les actions utilisent `lfs: false`, et
`.dockerignore` exclut `data/`. Elles ne peuvent donc pas produire automatiquement
le vrai historique, les tables Iceberg ni des modèles entraînés sur celui-ci.

## 6. GHCR - publier l'image Docker par GitHub Actions

Dans le repository GitHub :

1. **Settings -> Actions -> General** : verifier que les workflows sont autorises
   et que le workflow est autorise a utiliser `GITHUB_TOKEN` pour les packages.
2. Apres le merge sur `main`, voir l'onglet **Actions**.
3. Le workflow `CD - publier dashboard sur GHCR` lance ses tests, construit
   l'image, puis la pousse dans **Packages**.
4. Nom d'image (tout en minuscules) :
   `ghcr.io/aeroguard-morocco/aeroguard-platform-dashboard:latest`
5. Il existe aussi un tag immuable egal au SHA du commit, recommande pour deployer.
6. Selon la visibilite du package (prive par defaut), le VPS aura besoin d'un
   compte avec droits `read:packages`. Rendre public un package de demo est
   possible si aucune donnee privee n'est incluse.

Il n'est PAS necessaire de creer un secret GHCR pour publier depuis une Action :
le workflow utilise automatiquement `${{ secrets.GITHUB_TOKEN }}` et `packages:write`.

## 7. Deployer sur un VPS avec GitHub Actions (mode demo)

Il vous faut un VPS Linux sur lequel Docker/Compose sont deja installes et un
utilisateur distant ayant acces au groupe Docker. Cela constitue une ressource
externe **non creee par les fichiers de ce depot**.

### 7.1. Preparer le serveur

Sur le VPS (session SSH admin) :

```bash
sudo apt-get update
sudo apt-get install -y ca-certificates curl
# Suivre ensuite la methode officielle d installation Docker Engine + Compose :
# https://docs.docker.com/engine/install/ubuntu/
# Ne pas melanger docker.io du systeme avec docker-ce du depot Docker.
sudo systemctl enable --now docker
# Configuration de l'acces Docker du compte deploy : faite par l'admin
# (appartenance au groupe docker = privileges equivalents a root).
```

Si `docker-compose-plugin` est absent dans les depots systeme, installer le
plugin Docker Compose depuis les paquets officiels Docker. Verifier :

```bash
docker --version
docker compose version
```

### 7.2. Secrets GitHub a ajouter

Dans GitHub : **Settings -> Secrets and variables -> Actions -> New repository
secret** ; ou, preferable, **Settings -> Environments -> demo** pour les secrets
limites a l'environnement de demonstration.

| Secret | Valeur attendue |
|---|---|
| `VPS_HOST` | IP ou nom DNS du VPS |
| `VPS_USER` | Utilisateur SSH non-root autorise a utiliser Docker |
| `VPS_SSH_KEY` | Cle privee SSH *dediee au deploiement* ; ne jamais committer |
| `VPS_KNOWN_HOSTS` | Entree known_hosts du serveur, empreinte verifiee hors bande |
| `GHCR_USER` | Compte GitHub pouvant lire l'image (si package prive) |
| `GHCR_READ_TOKEN` | Token a droits minimaux `read:packages` (si prive) |

Ne PAS generer `VPS_KNOWN_HOSTS` a l'aveugle dans le workflow via `ssh-keyscan`
car cela ne verifierait pas l'identite du serveur. Recuperer la cle publique
et confirmer son empreinte par le fournisseur/administrateur du VPS.

### 7.3. Declencher le workflow de deploiement

1. Attendre que `publish-ghcr.yml` ait termine et que le tag existe dans GHCR.
2. Ouvrir **Actions -> CD - deployer demo sur VPS (manuel)**.
3. Cliquer **Run workflow** et indiquer `image_tag = <SHA du commit>`
   (ou `latest` pour un test rapide, moins reproductible).
4. Le workflow copie `docker-compose.demo.yml`, configure l'image, se connecte
   au GHCR si necessaire, puis execute `docker compose pull && up -d`.
5. Il verifie que `http://127.0.0.1:8501/_stcore/health` retourne HTTP 200
   depuis le VPS.
6. URL de test : `http://IP_DU_VPS:8501` si le pare-feu autorise ce port.

Pour un site public : mettre un reverse proxy HTTPS (Caddy/Nginx), restreindre
les ports et proteger l'interface si des donnees non synthetiques sont exposees.
**MongoDB n'est jamais expose au reseau public par le Compose demo.**

Pour surveiller sur le VPS :

```bash
cd ~/aeroguard
docker compose -f docker-compose.demo.yml ps
docker compose -f docker-compose.demo.yml logs -f dashboard
```

## 8. Pipeline complet local ou sur un serveur puissant

### 8.1. Retrouver VOS vrais datasets

```powershell
git lfs install
git lfs pull
python -m scripts.verify_inputs
```

Les fichiers `data/.../*.jsonl` presents dans un ZIP GitHub sont parfois des
**pointeurs Git LFS** et non les datasets. Ne pas confondre un pointeur ~130 octets
avec le contenu de plusieurs gigaoctets.

### 8.2. Creer un environnement de developpement

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements-iceberg-flink.txt
Copy-Item .env.example .env
```

Configuration dans `.env` pour des sources reelles :

```dotenv
AEROGUARD_DEMO=0
AEROGUARD_AUTO_COLLECT=0
AEROGUARD_MODEL_SUBDIR=models
```

### 8.3. D'abord tester le Lakehouse sur du synthetique

```powershell
python -m scripts.make_demo_inputs
$env:AEROGUARD_DEMO="1"
python -m scripts.pipeline run-all
```

Ce test necessite Spark, Java 17 et les JAR Iceberg resolus depuis Maven.
Voir `docs/PROCESSUS_COMPLET_AIRFLOW_ML.md`. Les tables demo sont separees des
vraies tables ; l'integration Spark/Iceberg doit etre verifiee sur votre machine.

### 8.4. Airflow + Infrastructure en conteneurs

```powershell
docker compose up -d --build kafka mongodb flink-jobmanager flink-taskmanager

docker compose --profile streaming run --rm --no-deps mongo-sink python -m scripts.create_topics

docker compose --profile streaming up -d --build mongo-sink

docker compose --profile airflow up -d --build airflow
```

Airflow : <http://localhost:8080> (local seulement).
Flink : <http://localhost:8081> (local seulement).

Dans Airflow, declencher `aeroguard_iceberg_medallion` (12 etapes). Il construit
Bronze, Silver, Gold, entraine les modeles, les evalue et publie un manifeste.
Lancer ensuite, **une seule fois**, le job Flink :

```powershell
docker compose exec flink-jobmanager flink run -d -py /opt/flink/usrlib/streaming/flink_job.py
```

Pour un rejeu : DAG `aeroguard_replay_demo`. Il publie la meteo avant les vols.
Pour du direct : `docker compose --profile live up -d --build
flight-producer weather-producer` apres obtention des identifiants API.

Pour le dashboard connecte au vrai pipeline :

```powershell
docker compose --profile dashboard up -d --build dashboard
```

Puis <http://localhost:8501>. La carte live/replay affiche ce qui se trouve
veritablement dans MongoDB, pas des points inventes. L'onglet Gold lit les
exports Parquet si la machine les contient. Les resultats ML doivent etre
produits avant que Flink charge un bundle entrainé.

### 8.5. Verifier les 3 DAGs et la chaine de bout en bout

- `aeroguard_iceberg_medallion` termine vert, manifestes/quality gates OK.
- `aeroguard_streaming_monitor` verifie Kafka, un job Flink RUNNING, MongoDB.
- `aeroguard_replay_demo` a publie météo et vols sur Kafka.
- `streaming.mongo_sink` consomme le topic `aviation.flights.scored`.
- `db.positions_current` augmente, `db.alerts` si anomalies, `db.predictions`
  uniquement si bundle modele charge et valeurs requises presentes.
- Tableau de bord `live` et `replay` ne se melangent pas.
- Test de restart : redemarrer `mongo-sink`, verifier l'idempotence `_id`.

**Limite de validation :** les tests pure-Python ne prouvent pas encore que
Spark/Iceberg, PyFlink Kafka, MongoDB et les DAGs fonctionnent sur votre VPS.
Leur verification est une recette d'integration a effectuer sur l'infrastructure.

## 9. Deploiement full-stack depuis GitHub Actions (option EXPERIMENTALE)

Un quatrieme workflow `deploy-full-experimental.yml` est disponible, sur
**declenchement manuel uniquement** dans l'environnement GitHub `full-stack`.
Il n'est PAS une preuve que la chaine complete fonctionne en production.

Avant de le lancer, l'administrateur du VPS doit :

1. Prevoir assez de RAM/disque pour Kafka, Spark (Airflow), Flink et MongoDB,
   et mettre en place les volumes sauvegardes et la securite reseau.
2. Cloner **une fois** le depot sous `$HOME/aeroguard-platform` pour l'utilisateur
   SSH, activer Git LFS, et autoriser le compte VPS a lire le depot/les objets LFS.
3. Creer un fichier `.env` sur le VPS, hors Git, avec `AEROGUARD_DEMO=0`,
   `AEROGUARD_AUTO_COLLECT=0`, autres parametres necessaires.
4. Configurer les memes secrets SSH dans l'environnement GitHub `full-stack`.
5. S'assurer qu'il n'existe aucune modification locale suivie sur ce clone.

Ensuite : `Actions -> CD - deploiement stack complete sur VPS
(experimental) -> Run workflow`. Cela effectue `git pull --ff-only`, `git lfs
pull`, puis construit/demarre les conteneurs. **Cela NE soumet PAS le job Flink
et NE declenche PAS le DAG batch automatiquement**, pour eviter de dupliquer
les travaux de plusieurs gigaoctets. Effectuer le reste selon la section 8.

Pour une demo accessible immediatement sans ces ressources, utiliser uniquement
le workflow `deploy-demo.yml`. Ne pas exposer Airflow/Flink/Mongo au public.

## 10. Roles et ordre de integration de l'equipe

| Membre | Livrable | Validation |
|---|---|---|
| M1 Data Engineer / DevOps | Producers, topics, Airflow DAGs, CI/GHCR/VPS | CI verte, services Kafka & Airflow accessibles, DAG termine |
| M2 Big Data | Iceberg Bronze/Silver/Gold, Spark, Flink, Mongo Sink | Quality gates, Flink RUNNING, documents Mongo, aucune contamination live/replay |
| M3 Data Scientist/BI | EDA, ML A/B, validation holdout, dashboard | Rapport ML, bundle SHA, carte/alertes/indicateurs visibles |

## 11. Problemes frequents

- **CI echoue parce que data/LFS manque** : n'exigez PAS de fichier reel en CI ;
  utilisez `lfs: false` et des donnees synthetiques dans les tests.
- **GHCR package interdit (403)** : verifier `packages:write`, politique de
  l'organisation et acces du repository au package.
- **SSH Permission denied** : verifier utilisateur, cle dediee, `authorized_keys`
  et le secret `VPS_KNOWN_HOSTS` (sans desactiver la verification).
- **Image GHCR pull denied** : image privee, token `read:packages` manquant.
- **URL 8501 inaccessible** : pare-feu, bind `DASHBOARD_BIND`, reverse proxy.
- **Carte vide dans la demo** : verifier `docker compose ... logs demo-seed` et
  la base `aeroguard_demo`. Aucun flux d'API n'est requis en demo.
- **Carte vide en live** : verifier producteurs, topics, Flink RUNNING, Mongo sink.
- **Bronze echoue avec LFS** : `git lfs pull` dans le clone reel ; verifier
  permissions de partage ADS-B Exchange avant de transmettre les archives.
- **Modeles pas actifs** : `ml/models/` est ignore par Git ; monter les modeles
  localement et re-soumettre Flink apres leur entrainement. Le build CI
  n'entraine pas les modeles sur 5.2 Go.

## 12. Sources techniques

- [GitHub - publier des images Docker](https://docs.github.com/en/actions/tutorials/publish-packages/publish-docker-images)
- [GitHub - packages et GitHub Actions](https://docs.github.com/en/packages/managing-github-packages-using-github-actions-workflows/publishing-and-installing-a-package-with-github-actions)
- [Apache Iceberg - Spark](https://iceberg.apache.org/docs/latest/spark-getting-started/)
- [Apache Flink - Kafka](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/)
