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

Les évolutions de schéma pour une base existante sont fournies dans `sql/migrations/` et doivent être appliquées dans l'ordre. Exemple pour la migration DATA-05-10 avec les identifiants par défaut :

```powershell
Get-Content -Raw sql/migrations/001_data_05_10_postgres_idempotency.sql | docker compose --env-file .env -f infra/docker-compose.yml exec -T postgres psql -v ON_ERROR_STOP=1 -U air_quality -d air_quality
```

Adaptez `-U` et `-d` si les valeurs de `.env` ont été personnalisées. Le dépôt ne lance pas encore les migrations automatiquement.

## Pipeline Spark Structured Streaming

Après le démarrage de Kafka et PostgreSQL, la migration du schéma et la création des topics, le pipeline peut être lancé depuis la racine du dépôt :

```powershell
python -m src.streaming.pipeline
```

Sous Windows, configurez `PYSPARK_PYTHON` pour pointer sur l'interpréteur du projet avant de démarrer Spark :

```powershell
$python = (Resolve-Path .\.venv\Scripts\python.exe).Path
$env:PYSPARK_PYTHON = $python
& $python -m src.streaming.pipeline
```

PySpark 3.5.10 utilise Hadoop 3.3.4. Sous Windows, définissez `HADOOP_HOME` vers un dossier Hadoop contenant `bin\winutils.exe` (par exemple `C:\hadoop`). Construisez cet exécutable à partir du tag officiel Apache Hadoop `rel/release-3.3.4` avec Visual Studio Build Tools et le SDK Windows ; n'utilisez pas de binaire précompilé provenant d'une source tierce. Configurez `JAVA_HOME` vers un JDK pris en charge par Spark, tel que JDK 17.

Pour la session PowerShell courante, adaptez le chemin du JDK puis configurez les variables avant de lancer Spark :

```powershell
$env:JAVA_HOME = 'C:\Path\To\jdk-17'
$env:Path = "$env:JAVA_HOME\bin;$env:Path"
$env:HADOOP_HOME = 'C:\hadoop'
```

Le processus démarre une seule lecture de `raw_data` et une seule requête Spark. Chaque microbatch est validé, nettoyé et analysé une fois, puis distribué vers PostgreSQL, `processed_data`, `anomalies` et le calcul des métriques. Les messages rejetés sont comptés par raison et exclus des sorties métier.

Créez les topics, démarrez le pipeline et attendez le journal `Started single pipeline query` avant de lancer le producteur sur `raw_data` :

```powershell
$python = (Resolve-Path .\.venv\Scripts\python.exe).Path
$env:PYSPARK_PYTHON = $python
& $python -m src.streaming.kafka_producer --create-topics --events-per-sensor 0
& $python -m src.streaming.pipeline
```

Lancez le producteur dans un autre terminal après le message de démarrage. Docker Compose fournit Kafka et PostgreSQL ; Spark s'exécute dans l'environnement Python local.

La requête utilise un seul checkpoint, configuré par `DATAOPS_CHECKPOINT_PIPELINE`. Par défaut, le dossier est `%LOCALAPPDATA%\air-quality-dataops\data-05-11\pipeline` sous Windows (ou `~/.cache/air-quality-dataops/data-05-11/pipeline` ailleurs). Le checkpoint est créé s'il n'existe pas et sa capacité d'écriture est vérifiée avant de créer Spark. L'orchestrateur refuse un chemin identique ou parent/enfant des anciens emplacements de checkpoint connus. Les anciennes variables `DATAOPS_CHECKPOINT_PROCESSED`, `DATAOPS_CHECKPOINT_ANOMALIES`, `DATAOPS_CHECKPOINT_POSTGRES` et `DATAOPS_CHECKPOINT_METRICS` ne configurent plus le pipeline ; leurs dossiers ne sont ni supprimés ni réutilisés.

Pour migrer, arrêtez l'ancien pipeline, conservez ses quatre dossiers, puis configurez un nouveau chemin distinct dans `DATAOPS_CHECKPOINT_PIPELINE`. Le nouveau checkpoint ne peut pas reprendre les offsets répartis entre les quatre anciens checkpoints. Sur un checkpoint neuf, `DATAOPS_KAFKA_STARTING_OFFSETS` vaut `latest` par défaut ; `earliest` peut être choisi explicitement pour relire les messages encore retenus dans Kafka. Quand un checkpoint existe déjà, Spark reprend les offsets qu'il contient et l'option `startingOffsets` ne les remplace pas. Après perte du nouveau checkpoint, un démarrage `latest` ne garantit pas la reprise des messages antérieurs au redémarrage. Une relecture depuis `earliest` peut republier des messages Kafka ; PostgreSQL reste idempotent selon l'identité source, mais aucun exactly-once global n'est garanti.

Aucun seuil d'anomalie métier n'est activé par défaut. Configurez `DATAOPS_ANOMALY_RULES_JSON` uniquement avec des seuils approuvés par l'équipe ; sa valeur doit être un objet JSON indexé par mesure, contenant les bornes et niveaux de sévérité associés. Le DataFrame d'anomalies calculé est transmis tel quel à PostgreSQL et au publisher Kafka.

Le callback écrit d'abord PostgreSQL, puis `processed_data`, puis `anomalies`. Une erreur d'une sortie métier échoue le microbatch et permet à Spark de le rejouer ; les upserts PostgreSQL protègent les lignes en base, mais des doublons Kafka sont possibles si une publication avait réussi avant l'échec d'une sortie suivante. Les journaux incluent l'identifiant de requête et `batch_id`. Les métriques sont calculées et journalisées en mémoire, sans persistance. Les payloads rejetés et leurs valeurs ne sont pas conservés ; seuls leurs comptes par raison sont rapportés.

### Test Kafka-Spark-PostgreSQL de bout en bout

Le test complet est opt-in et exige un Kafka local, les tables PostgreSQL initialisées et la migration DATA-05-10 appliquée. Il refuse toute base autre que `dataops_test` et n'accepte que des topics distincts préfixés `dataops_test_`. Les hôtes non locaux sont refusés à moins de définir explicitement `DATAOPS_E2E_ALLOW_REMOTE_ENDPOINTS=1`. Configurez les variables suivantes avec les identifiants de votre conteneur de test (aucun mot de passe par défaut n'est fourni) :

```powershell
$env:DATAOPS_E2E_ENABLE = '1'
$env:DATAOPS_E2E_KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
$env:DATAOPS_E2E_RAW_TOPIC = 'dataops_test_raw'
$env:DATAOPS_E2E_PROCESSED_TOPIC = 'dataops_test_processed'
$env:DATAOPS_E2E_ANOMALIES_TOPIC = 'dataops_test_anomalies'
$env:DATAOPS_E2E_POSTGRES_HOST = 'localhost'
$env:DATAOPS_E2E_POSTGRES_PORT = '5433'
$env:DATAOPS_E2E_POSTGRES_DB = 'dataops_test'
$env:DATAOPS_E2E_POSTGRES_USER = '<utilisateur du conteneur de test>'
$env:DATAOPS_E2E_POSTGRES_PASSWORD = '<mot de passe du conteneur de test>'
# Décommentez uniquement si les services E2E dédiés sont distants :
# $env:DATAOPS_E2E_ALLOW_REMOTE_ENDPOINTS = '1'
$python = (Resolve-Path .\.venv\Scripts\python.exe).Path
$env:PYSPARK_PYTHON = $python
& $python -m pytest tests/integration/test_streaming_pipeline_e2e.py -v
```

Ce test crée les topics dédiés s'ils manquent, envoie un événement valide, un événement anormal selon une règle explicitement définie dans le test et un événement au statut inactif rejeté par la validation, puis vérifie les sorties Kafka, les métriques, les lignes PostgreSQL, la relation anomalie-mesure et la reprise après redémarrage. Il nettoie uniquement les lignes PostgreSQL portant les identifiants de capteurs qu'il a générés. Il ne supprime pas les topics.

Les sorties Kafka et PostgreSQL utilisent des checkpoints et transactions distincts. Le pipeline ne garantit pas une livraison exactly-once commune entre Kafka et PostgreSQL ; les vérifications d'idempotence portent sur l'identité Kafka stockée en base.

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
- `airflow/dags/` : futurs DAGs d'orchestration
- `tests/` : tests unitaires et d'intégration
- `docs/` : documentation du projet

## État d'avancement

- Phase 1 : générateur IoT, contrat JSON, tests de validation et intégration Kafka (broker KRaft 4.1.1, topics `raw_data`/`processed_data`/`anomalies`, producteur Python) réalisés.
- Phase 1 : composants de lecture, validation, nettoyage, métriques, détection d'anomalies, publications Kafka et écriture PostgreSQL présents dans `src/streaming/`. Le pipeline est orchestré par une seule requête Spark ; sa validation E2E réelle dépend de l'exécution contre Kafka et PostgreSQL de test.
- Phases suivantes : orchestration Airflow, cycle de vie MLflow, API de prédiction, catalogue et tableaux de bord.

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

Trois topics sont requis : `raw_data`, `processed_data` et `anomalies`.

```powershell
docker compose --env-file .env -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic raw_data --partitions 3 --replication-factor 1
docker compose --env-file .env -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic processed_data --partitions 3 --replication-factor 1
docker compose --env-file .env -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic anomalies --partitions 3 --replication-factor 1
```

Vérifier la liste des topics :

```powershell
docker compose --env-file .env -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

### Publier les événements du simulateur dans `raw_data`

```powershell
py -m src.streaming.kafka_producer --sensors 5 --events-per-sensor 10
```

L'option `--create-topics` crée automatiquement les trois topics s'ils
n'existent pas encore :

```powershell
py -m src.streaming.kafka_producer --create-topics --sensors 5 --events-per-sensor 10
```

### Lire les messages (test)

Avec le consommateur Python :

```powershell
py -m src.streaming.kafka_consumer --topic raw_data --max-messages 10
```

Ou avec le consommateur en console intégré au conteneur Kafka :

```powershell
docker compose --env-file .env -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic raw_data --from-beginning --max-messages 10
```
