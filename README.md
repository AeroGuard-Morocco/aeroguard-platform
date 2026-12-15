# AeroGuard Morocco

## Intelligent Air Traffic & Weather Analytics Platform

Projet académique Big Data & Applications — ENSIAS.

### Présentation

AeroGuard Morocco est une plateforme Big Data de surveillance analytique du trafic aérien lié au Maroc et de détection des anomalies contextualisées par les conditions météorologiques.

### Objectifs

- Collecter les données aéronautiques et météorologiques en temps réel.
- Construire un pipeline Big Data de bout en bout.
- Analyser les trajectoires des avions.
- Détecter les observations atypiques.
- Développer un tableau de bord interactif.
- Déployer une démonstration accessible en ligne.

### Architecture

OpenSky + Open-Meteo → Python → Kafka → Spark Structured Streaming → MongoDB + Delta Lake → Streamlit.

Orchestration : Apache Airflow.

### Technologies

Python, Apache Kafka, Apache Spark, Delta Lake, MongoDB, Apache Airflow, Scikit-learn, Streamlit, Docker et GitHub Actions.

### Équipe

| Membre      | Responsabilité       |
| ----------- | -------------------- |
| À compléter | Data Engineering     |
| À compléter | Big Data Engineering |
| À compléter | Data Science         |
| À compléter | BI et DataOps        |

### Roadmap

- [ ] J0 — Initialisation et cadrage
- [ ] J1 — Étude des sources et cahier des charges
- [x] J2 — Lakehouse [Bronze](docs/lakehouse/bronze_validation.md) et [Silver](docs/lakehouse/silver_batch.md)
- [x] J3 — [Kafka et simulateur de rejeu](docs/replay/kafka.md)
- [ ] J4 — Streaming [Bronze](docs/lakehouse/bronze_streaming.md) et [Silver](docs/lakehouse/silver_streaming.md), [détection](docs/lakehouse/anomalies.md) et alertes MongoDB
- [ ] J5 — Airflow et qualité
- [ ] J6 — Intégration et déploiement

### Analyse, ML et dashboard (Membre 3)

Python 3.11, versions figées dans `requirements-m3.txt` :

```powershell
py -3.11 -m venv .venv
.venv\Scripts\activate
pip install -r requirements-m3.txt
python ml/train.py
streamlit run dashboard/app.py
```

Exploration : `notebooks/01_exploration.ipynb` · Rapport d'expérience : `reports/ml_report.md` ·
Documentation complète (choix des modèles, résultats, livraison à M2) : [ml/README.md](ml/README.md).

### Sources de données

- OpenSky Network
- Open-Meteo
- Aviation Weather Center
- Copernicus Climate Data Store
- OurAirports

### Limites

Prototype académique non certifié pour le contrôle aérien ou la sécurité opérationnelle des vols.
