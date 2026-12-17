# Air Quality DataOps/MLOps

Plateforme universitaire de surveillance de la qualité de l'air. Le dépôt fournit PostgreSQL, Kafka, un générateur de capteurs IoT et une API de diffusion en temps réel.
## Prérequis

- Git
- Python 3.11 ou plus récent
- Docker Desktop avec Docker Compose v2

Vérifier les installations :

```powershell
py --version
docker --version
docker compose version
```

## Démarrage rapide (Windows PowerShell)

Depuis la racine du dépôt :

1. Créer le fichier local de configuration à partir du modèle :

   ```powershell
   Copy-Item .env.example .env
   ```

2. Démarrer PostgreSQL et Kafka :

   ```powershell
   docker compose --env-file .env -f infra/docker-compose.yml up -d
   docker compose --env-file .env -f infra/docker-compose.yml ps
   ```

   Le broker Kafka écoute sur `localhost:9092`. Voir la section « Kafka (streaming) » pour créer les topics et publier les événements.

3. Créer et activer l'environnement Python :

   ```powershell
   py -m venv .venv
   .\.venv\Scripts\Activate.ps1
   py -m pip install --upgrade pip
   py -m pip install -r requirements.txt
   ```

4. Vérifier que PostgreSQL répond :

   ```powershell
   docker compose --env-file .env -f infra/docker-compose.yml exec postgres pg_isready -U air_quality -d air_quality
   ```

La base écoute sur `localhost:5432` par défaut. Les paramètres de connexion se trouvent dans `.env`; adaptez la commande de vérification si vous changez l'utilisateur ou le nom de la base.

Au premier démarrage avec un volume PostgreSQL vide, `sql/init.sql` crée les tables et index du projet. Les scripts d'initialisation PostgreSQL ne sont pas rejoués si le volume `postgres_data` existe déjà. Pour recréer la base après une modification du schéma, sauvegardez d'abord les données utiles, puis utilisez la commande de réinitialisation ci-dessous.

## Configuration

`.env.example` documente les variables nécessaires à PostgreSQL et à Kafka. Modifiez les valeurs dans `.env` pour votre environnement local. Le fichier `.env` est ignoré par Git : ne commitez jamais de mot de passe ou de secret réel. Les valeurs fournies dans l'exemple sont réservées au développement local.

## Arrêter et réinitialiser l'infrastructure

Les commandes suivantes arrêtent tous les services (PostgreSQL et Kafka).

Arrêter les conteneurs en conservant les données :

```powershell
docker compose --env-file .env -f infra/docker-compose.yml down
```

Supprimer aussi les volumes et toutes les données locales (PostgreSQL et Kafka) :

```powershell
docker compose --env-file .env -f infra/docker-compose.yml down --volumes
```

## Structure

- `infra/` : services locaux Docker Compose (PostgreSQL, Kafka)
- `src/ingestion/` : simulateur de capteurs IoT
- `src/streaming/` : producteur et consommateur Kafka
- `src/` : code applicatif organisé par domaine
- `airflow/dags/` : DAGs d'orchestration (voir `airflow/README.md` pour le démarrage local)
- `tests/` : tests unitaires et d'intégration
- `docs/` : documentation du projet

## État d'avancement

- DATA-03 à DATA-05 : génération IoT, validation et nettoyage Pandas, détection d'anomalies, métriques, persistance PostgreSQL et publication Kafka réalisés.
- Les événements rejetés sont publiés dans `invalid_events`; le worker ne commit les offsets qu'après confirmation des sorties.
- DATA-09 : catalogue de données, contrôles Data Quality et dashboards Streamlit réalisés; DATA-07 : entraînement et suivi des modèles dans MLflow opérationnels.

## Développement

Le travail se fait sur des branches `feature/*`, `fix/*` ou `docs/*`, puis est intégré à `develop` par Pull Request. `main` est réservée aux versions stables. Aucun push direct vers `main`.

## Simulateur IoT

### API de génération en temps réel

L'API expose l'inventaire des capteurs et un flux continu Server-Sent Events
(SSE). Après installation des dépendances, démarrer le service depuis la racine :

```powershell
py -m src.ingestion.sensor_api
```

- `GET http://localhost:8000/health` : état du service ;
- `GET http://localhost:8000/sensors?count=5` : inventaire simulé ;
- `GET http://localhost:8000/events?sensor_count=5&interval_seconds=1` : flux SSE continu.

Les paramètres `anomaly_probability` et `missing_probability` (de 0 à 1)
permettent de régler les défauts simulés, par exemple
`/events?sensor_count=5&interval_seconds=2&anomaly_probability=0.05&missing_probability=0.02`.
Le flux peut être consommé avec un client SSE ou `curl -N` ; fermer la connexion
arrête la diffusion pour ce client. La documentation interactive est disponible
sur `http://localhost:8000/docs`.

Le module `src/ingestion/sensor_generator.py` génère des capteurs autour d'Agadir
et leurs événements JSON Lines. Chaque événement respecte le contrat du sujet :

- `sensor_id` : identifiant du capteur ;
- `timestamp` : date ISO 8601 en UTC ;
- `location` : objet avec `lat` et `lon` ;
- `measurements` : `pm2_5`, `pm10`, `no2`, `o3` (µg/m³), `temperature` (°C) et `humidity` (%) ;
- `status` : `active` pour les événements émis.

Les valeurs suivent des variations journalières et saisonnières simplifiées :
pointes de trafic le matin et le soir, ozone en journée, et températures et
humidités qui évoluent avec l'heure et la saison. Les mesures successives sont
corrélées pour éviter des changements brusques dus au seul bruit aléatoire.
Des pics de pollution et des défauts de capteur (décalage de température ou
d'humidité) sont simulés occasionnellement. Chaque mesure peut aussi être
absente (`null` en JSON). Ces données restent synthétiques et ne sont pas
calibrées sur des relevés météorologiques ou de pollution réels d'Agadir.
Par défaut, la probabilité est de 2 % par mesure pour une anomalie et de 1 %
pour une valeur manquante ; ces taux sont configurables avec
`--anomaly-probability` et `--missing-probability` (entre 0 et 1). Le générateur ignore les capteurs inactifs. Pour
respecter ce contrat, le consommateur devra décomposer `measurements` avant
l'insertion dans `air_quality_measurements` ; `timestamp` correspond à la
colonne SQL `measured_at`, et `location` aux coordonnées du capteur.

Depuis la racine du dépôt, lancer la capture simulée :

```powershell
py -m src.ingestion.sensor_generator --sensors 5 --events-per-sensor 10 --interval-seconds 60 --missing-probability 0.01 --anomaly-probability 0.02
```

La commande écrit un événement JSON par ligne dans la sortie standard. Pour
lancer les tests du projet :

```powershell
py -m pytest -q
```

`validate_event(event)` vérifie le contrat. Les fonctions `generate_event`,
`generate_events` et `simulate_capture` sont importables pour l'intégration.

## Kafka (streaming)

Le projet utilise un broker Apache Kafka 4.1.1 en mode KRaft (sans ZooKeeper),
exécuté via Docker Compose. Il sert de couche de messagerie entre le simulateur
IoT et les traitements streaming.

### Démarrer le broker

Le service `kafka` est défini dans `infra/docker-compose.yml` et démarre en
même temps que PostgreSQL :

```powershell
docker compose --env-file .env -f infra/docker-compose.yml up -d
docker compose --env-file .env -f infra/docker-compose.yml ps
```

Vérifier la disponibilité du broker :

```powershell
docker inspect --format='{{.State.Health.Status}}' air-quality-kafka
docker compose --env-file .env -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092
```

Le broker écoute sur `localhost:9092`.

### Créer les topics

Quatre topics sont requis : `raw_data`, `processed_data`, `anomalies` et `invalid_events`.

```powershell
docker compose --env-file .env -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic raw_data --partitions 3 --replication-factor 1
docker compose --env-file .env -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic processed_data --partitions 3 --replication-factor 1
docker compose --env-file .env -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic anomalies --partitions 3 --replication-factor 1
docker compose --env-file .env -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic invalid_events --partitions 3 --replication-factor 1
```

Vérifier la liste des topics :

```powershell
docker compose --env-file .env -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

### Publier les événements du simulateur dans `raw_data`

```powershell
py -m src.streaming.kafka_producer --sensors 5 --events-per-sensor 10
```

L'option `--create-topics` crée automatiquement les quatre topics s'ils
n'existent pas encore :

```powershell
py -m src.streaming.kafka_producer --create-topics --sensors 5 --events-per-sensor 10
```

### Lancer le worker DATA-05

Dans un terminal séparé, démarrer le worker avant de publier de nouveaux événements :

```powershell
py -m src.streaming.pipeline
```

Le worker valide et nettoie les lots, écrit les mesures dans PostgreSQL, puis
publie les événements traités, les anomalies et les rejets dans leurs topics dédiés.

### Lire les messages (test)

Avec le consommateur Python :

```powershell
py -m src.streaming.kafka_consumer --topic raw_data --max-messages 10
```

Ou avec le consommateur en console intégré au conteneur Kafka :

```powershell
docker compose --env-file .env -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic raw_data --from-beginning --max-messages 10
```
## Dashboard Streamlit (DATA-09)

Le dashboard utilise la base de test PostgreSQL configurée dans `.env`. Il se connecte en lecture seule. Les paramètres utilisés sont `POSTGRES_HOST`, `POSTGRES_CONNECT_PORT` (ou `POSTGRES_PORT`), `POSTGRES_DB`, `POSTGRES_USER` et `POSTGRES_PASSWORD`.

La page **DataOps** lit les exécutions Airflow via son API. Ajoute à `.env` les variables `AIRFLOW_API_URL`, `AIRFLOW_API_USERNAME` et `AIRFLOW_API_PASSWORD` (elles sont présentes dans `.env.example`). En local, l'URL est `http://localhost:8080`. Les identifiants doivent correspondre à `_AIRFLOW_WWW_USER_USERNAME` et `_AIRFLOW_WWW_USER_PASSWORD` utilisés par `airflow/docker-compose.yaml`; leurs valeurs par défaut sont `airflow` / `airflow`. Si tu modifies le compte administrateur Airflow, mets à jour ces trois variables avant de lancer le dashboard.

### Lancer l'application

Depuis la racine du dépôt, avec l'environnement `.venv` activé :

```powershell
python -m streamlit run src/dashboard/Overview.py
```

Ouvrir l'adresse locale affichée par Streamlit. Les pages disponibles sont :

- **Overview** : résumé des indicateurs Air Quality, Data Quality, DataOps et MLOps.
- **Air Quality** : filtres par période et par capteur, tendances et dernières mesures avec leurs unités.
- **Catalogue** : recherche des tables, topics et champs documentés.
- **Data Quality** : consultation des derniers résultats qualité enregistrés dans PostgreSQL.
- **DataOps** : suivi des exécutions Airflow. **MLOps** : comparaison des métriques réelles des modèles suivis dans MLflow. Pour démarrer MLflow et Airflow et lancer l’entraînement, suivre les instructions de `airflow/README.md`.

### Démonstration avec des données de test

Suivre les sections « Publier les événements du simulateur dans `raw_data` » et « Lancer le worker DATA-05 » ci-dessus pour générer et traiter des données de test.

Avant la première utilisation, appliquer les scripts SQL dans cet ordre :

```powershell
Get-Content -Raw sql/data_catalogue.sql | docker compose --env-file .env -f infra/docker-compose.yml exec -T postgres psql -U air_quality -d air_quality
Get-Content -Raw sql/seed_data_catalogue.sql | docker compose --env-file .env -f infra/docker-compose.yml exec -T postgres psql -U air_quality -d air_quality
Get-Content -Raw sql/data_quality_checks.sql | docker compose --env-file .env -f infra/docker-compose.yml exec -T postgres psql -U air_quality -d air_quality
```

Pour enregistrer les derniers résultats Data Quality :

```powershell
docker compose --env-file .env -f infra/docker-compose.yml exec postgres psql -U air_quality -d air_quality -c "SELECT run_data_quality_checks();"
```

Ensuite, ouvrir la page Overview, puis Air Quality pour essayer les filtres de période et de capteur.

### Lancer les tests

Depuis la racine du dépôt :

```powershell
py -m pytest -q
```
