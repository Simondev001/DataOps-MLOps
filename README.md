
# Air Quality DataOps/MLOps

## 1. Présentation

Air Quality DataOps/MLOps est un projet universitaire visant à concevoir une plateforme intelligente de surveillance de la qualité de l'air à partir de données générées par des capteurs IoT.

La plateforme permet de collecter, transmettre, traiter et stocker les mesures environnementales, tout en détectant les anomalies.

## 2. Objectifs

- Simuler des capteurs IoT et générer des mesures.
- Collecter et transmettre les événements avec Kafka.
- Valider et nettoyer les données.
- Détecter les anomalies.
- Stocker les résultats dans PostgreSQL.
- Préparer l'intégration des outils DataOps et MLOps.

## 3. Technologies utilisées

| Technologie | Rôle |
|---|---|
| Python 3.11+ | Développement et traitement |
| Apache Kafka | Transmission des événements |
| Pandas | Traitement et nettoyage des données |
| PostgreSQL | Stockage des données |
| Docker Compose | Gestion des services |
| FastAPI | API du simulateur IoT |
| Pytest | Tests |

## 4. Architecture

Le fonctionnement de la plateforme repose sur les étapes suivantes :

1. **Ingestion :** génération des données par les capteurs IoT simulés.
2. **Streaming :** transmission des événements vers Kafka (`raw_data`).
3. **Processing (DATA-05) :** consommation des événements par lots, validation et nettoyage avec Python et Pandas.
4. **Détection :** calcul des métriques et identification des anomalies.
5. **Stockage et publication :** enregistrement dans PostgreSQL et publication dans les topics `processed_data`, `anomalies` et `invalid_events` (avec le motif de rejet et les données source).

Le traitement DATA-05 utilise un worker Python sans dépendance à Spark ou PySpark.

## 5. Installation et démarrage

**Prérequis :** Git, Python 3.11+, Docker Desktop et Docker Compose v2.

Créer l'environnement et installer les dépendances :

```powershell
Copy-Item .env.example .env
py -m venv .venv
.\.venv\Scripts\Activate.ps1
py -m pip install -r requirements.txt
```

Démarrer les services :

```powershell
docker compose --env-file .env -f infra/docker-compose.yml up -d
```

Créer les topics Kafka :

```powershell
py -m src.streaming.kafka_producer --create-topics --events-per-sensor 0
```

Lancer le pipeline DATA-05 :

```powershell
py -m src.streaming.pipeline
```

Dans un autre terminal, générer les événements :

```powershell
py -m src.streaming.kafka_producer --sensors 5 --events-per-sensor 10
```

## 6. API du simulateur IoT

Démarrer l'API :

```powershell
py -m src.ingestion.sensor_api
```

Principaux endpoints :
- `GET /health` : état du service.
- `GET /sensors` : liste des capteurs.
- `GET /events` : diffusion des événements via SSE.

Documentation : http://localhost:8000/docs

## 7. Tests

Exécuter les tests du projet :

```powershell
py -m pytest -q
```

Les tests d'intégration nécessitent une configuration spécifique de Kafka et PostgreSQL.

## 8. Structure du projet

```text
├── airflow/
├── docs/
├── infra/
├── sql/
├── src/
│   ├── ingestion/
│   └── streaming/
├── tests/
├── .env.example
├── requirements.txt
└── README.md
```

## 9. État d'avancement et perspectives

**Réalisé :**
- Simulation des capteurs IoT.
- Intégration de Kafka.
- Traitement des données avec Python et Pandas.
- Détection des anomalies.
- Stockage dans PostgreSQL.
- Tests des différents modules.

**Perspectives :**
- Orchestration avec Apache Airflow.
- Suivi des modèles avec MLflow.
- Développement d'une API de prédiction.
- Visualisation et analyse des données.

## 10. Collaboration

Le développement est organisé autour de branches `feature/*`, `fix/*` et `docs/*`.

Les modifications sont proposées via des Pull Requests vers `develop`. La branche `main` est réservée aux versions stables.
