
# Air Quality DataOps/MLOps

## Présentation

Air Quality DataOps/MLOps est un projet universitaire visant à concevoir une plateforme intelligente de surveillance de la qualité de l'air à partir de données générées par des capteurs IoT.

La plateforme permet de collecter, transmettre, traiter, valider et stocker les mesures environnementales afin de faciliter leur exploitation et la détection des anomalies.

## Objectifs

- Simuler des capteurs IoT et générer des mesures de qualité de l'air.
- Collecter les événements en temps réel.
- Assurer la validation et le nettoyage des données.
- Détecter les anomalies.
- Stocker les données dans une base PostgreSQL.
- Préparer l'intégration des outils DataOps et MLOps.

## Technologies utilisées

| Technologie | Rôle |
|---|---|
| Python | Développement |
| Apache Kafka | Transmission des événements |
| Apache Spark | Traitement des flux |
| PostgreSQL | Stockage des données |
| Docker Compose | Gestion des services |
| Pytest | Tests |
| FastAPI | API du simulateur IoT |

## Architecture du projet

Le fonctionnement général repose sur les étapes suivantes :

1. **Ingestion :** génération des données à partir des capteurs IoT simulés.
2. **Streaming :** transmission des événements avec Kafka.
3. **Processing :** validation, nettoyage, calcul des métriques et détection des anomalies avec Spark.
4. **Storage :** stockage des mesures et des anomalies dans PostgreSQL.
5. **Exploitation :** préparation des futures fonctionnalités d'analyse et de prédiction.

## Prérequis

- Git
- Python 3.11 ou supérieur
- Docker Desktop
- Docker Compose v2

## Installation et démarrage

Depuis la racine du projet, sous Windows PowerShell :

**1. Préparer la configuration**

```powershell
Copy-Item .env.example .env
```

**2. Démarrer les services**

```powershell
docker compose --env-file .env -f infra/docker-compose.yml up -d
```

**3. Installer les dépendances Python**

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
py -m pip install -r requirements.txt
```

**4. Créer les topics Kafka**

```powershell
py -m src.streaming.kafka_producer --create-topics --events-per-sensor 0
```

**5. Lancer le pipeline Spark**

```powershell
py -m src.streaming.pipeline
```

Après le démarrage du pipeline, lancer le producteur dans un autre terminal :

```powershell
py -m src.streaming.kafka_producer --sensors 5 --events-per-sensor 10
```

## API du simulateur IoT

L'API peut être démarrée avec :

```powershell
py -m src.ingestion.sensor_api
```

Principaux endpoints :

- `GET /health` : vérification du service.
- `GET /sensors` : liste des capteurs.
- `GET /events` : diffusion des événements en temps réel (SSE).

Documentation interactive : `http://localhost:8000/docs`.

## Tests

Pour exécuter les tests du projet :

```powershell
py -m pytest -q
```

Les tests d'intégration nécessitent une configuration spécifique des services Kafka et PostgreSQL.

## Structure du projet

```text
├── airflow/
├── docs/
├── infra/
├── sql/
│   └── migrations/
├── src/
│   ├── ingestion/
│   └── streaming/
├── tests/
├── .env.example
├── requirements.txt
└── README.md
```

## État d'avancement

- Génération et simulation des données IoT.
- Intégration de Kafka pour la transmission des événements.
- Traitement des flux avec Spark Structured Streaming.
- Validation, nettoyage et détection des anomalies.
- Stockage des données dans PostgreSQL.
- Tests unitaires et tests d'intégration.

Les prochaines étapes concernent notamment l'orchestration avec Airflow, le suivi des modèles avec MLflow, l'API de prédiction et la visualisation des résultats.

## Collaboration

Le développement est organisé autour de branches `feature/*`, `fix/*` et `docs/*`.

Les modifications sont proposées par Pull Request vers `develop`. La branche `main` est réservée aux versions stables.
