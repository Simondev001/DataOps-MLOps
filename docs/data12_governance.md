# DATA-12 — Modèles, catalogue et monitoring

## Modèle MLflow approuvé

MLflow 3.18.1 utilise SQLite comme backend de tracking et de Registry dans le Compose du dépôt. Il prend en charge l’enregistrement du modèle. Le modèle enregistré porte le nom stable `air-quality-pm25`. Chaque candidat reçoit une version Registry et garde son run, ses paramètres, ses métriques et son artefact. Une relance pour le même run réutilise sa version.

L’entraînement sauvegarde également le jeu réellement utilisé (features et cible) en CSV, son SHA-256, les identifiants et horodatages d’entraînement dans les artefacts du run. Le jeu et le modèle évalué sont donc inspectables ensemble.

Les anciens runs terminés ne contiennent pas le jeu de référence DATA-12. Ils peuvent être enregistrés manuellement à partir de leur artefact et restent au statut Registered :

```powershell
docker compose --env-file .env -f airflow/docker-compose.yaml exec airflow-worker python -m src.mlops.model_registry register-run RUN_ID
```

Ils peuvent être comparés avec leurs métriques, mais le monitoring des distributions les marque `insufficient` tant qu’ils n’ont pas de référence DATA-12. Un run créé par les nouveaux entraînements contient cette référence.

Le workflow utilise des alias MLflow. Après entraînement, un modèle reste enregistré sans être servi par FastAPI.

```text
Training → Registered → Staging (validation humaine) → Production (approbation explicite)
```

La promotion vérifie un run fini et un RMSE sous `DATA12_MAX_RMSE` (15 par défaut). Un administrateur place la version en Staging, puis confirme la version et la promeut en Production. Chaque transition reçoit une étiquette horodatée dans MLflow. Une ancienne version marquée comme précédemment déployée peut être restaurée.

```powershell
docker compose --env-file .env -f airflow/docker-compose.yaml exec airflow-worker python -m src.mlops.model_registry staging 1 --reason "validation RMSE"
docker compose --env-file .env -f airflow/docker-compose.yaml exec airflow-worker python -m src.mlops.model_registry production 1 --reason "approbation responsable"
docker compose --env-file .env -f airflow/docker-compose.yaml exec airflow-worker python -m src.mlops.model_registry rollback 1 --reason "retour version approuvée"
```

FastAPI résout l’alias `production` à chaque requête et met uniquement l’artefact de la version résolue en cache pendant `MODEL_CACHE_TTL_SECONDS`. Une promotion suivante est détectée dès la requête suivante. Sans alias ou approbation valide, `/health` et `/predict` retournent HTTP 503. Une prédiction réussie enregistre aussi son lien de lineage dans PostgreSQL.

## Catalogue et lineage

Appliquer une fois `sql/data12_governance.sql` après les migrations du catalogue et DATA-11. Les tables existantes sont étendues de manière additive. Les synchronisations mettent à jour les objets et les champs par clés uniques.

Le DAG `data12_governance` s’exécute chaque jour. Il inventorie les tables et champs PostgreSQL, les topics Kafka, les DAGs chargés depuis le dossier Airflow, les runs de l’expérience MLflow, puis les versions Registry et leurs alias. Une source indisponible est indiquée dans les logs et fait échouer la tâche de synchronisation pour permettre son retry. PostgreSQL peut garder les métadonnées déjà collectées.

Les relations sont enregistrées seulement lorsqu’elles sont observables dans les traitements : identité de capteur et topic sur les mesures DATA-05, entrée et sortie du batch DATA-11, mesures sources et artefacts du run d’entraînement, version Registry issue du run, puis version et identifiant de prédiction FastAPI. Une écriture de prédiction échoue en 503 si son lineage PostgreSQL ne peut pas être consigné.

Les candidats historiques sans données de référence restent visibles comme runs Registry. Le monitoring les marque `insufficient` sans inventer leurs données d’entraînement.

## Model drift

Le DAG quotidien `data12_governance` compare l’alias Production à une fenêtre récente PostgreSQL de sept jours. Il vérifie le SHA-256 du CSV d’entraînement téléchargé avant de comparer les distributions.

Pour chaque feature du modèle (`pm10`, `no2`, `o3`, température et humidité) et sa cible PM2.5, le calcul compare les fonctions de distribution empiriques. Le score de Kolmogorov-Smirnov est le plus grand écart entre distributions. Un score supérieur ou égal à `DATA12_DRIFT_KS_THRESHOLD` (0,2 par défaut) déclenche une alerte.

Quand des valeurs réelles PM2.5 sont présentes, le batch calcule le RMSE récent. Il signale une dégradation si ce RMSE dépasse le RMSE de référence multiplié par `DATA12_RMSE_DEGRADATION_RATIO` (1,25 par défaut). En dessous de `DATA12_MIN_SAMPLES` (30 par défaut), le résultat est `insufficient` et aucune dérive n’est déclarée. L’historique va dans `model_monitoring_results`. Les alertes sont consignées dans les logs Airflow.

## Dashboard

- **DataOps** affiche les exécutions de chaque DAG, les mesures et anomalies PostgreSQL récentes, et les partitions ainsi que les offsets Kafka retenus.
- **Data Quality** affiche les derniers contrôles, leur historique, les détails de valeurs manquantes et des proportions Kafka estimées. La rétention Kafka peut modifier les proportions, elles sont signalées comme estimations.
- **Catalogue** inclut les tables, topics, DAGs, runs et versions, la date de synchronisation et les relations observées.
- **MLOps** conserve la comparaison des runs et affiche versions, RMSE, MAE, R², l’alias courant, les résultats et distributions du monitoring.

Les pages donnent un message d’indisponibilité lorsque les migrations ou les sources sont absentes.

## Installation et validation

Après avoir démarré PostgreSQL, Kafka, Airflow et MLflow avec les Compose existants, appliquer la migration :

```powershell
Get-Content -Raw sql/data12_governance.sql | docker compose --env-file .env -f infra/docker-compose.yml exec -T postgres psql -v ON_ERROR_STOP=1 -U air_quality -d air_quality
```

Rebuild Airflow pour intégrer le DAG et le code monté, puis redémarrer le stack :

```powershell
docker compose --env-file .env -f airflow/docker-compose.yaml build
docker compose --env-file .env -f airflow/docker-compose.yaml up -d
```

Les principaux réglages sont `MLFLOW_REGISTERED_MODEL_NAME`, `DATA12_MAX_RMSE`, `DATA12_WINDOW_DAYS`, `DATA12_MIN_SAMPLES`, `DATA12_DRIFT_KS_THRESHOLD` et `DATA12_RMSE_DEGRADATION_RATIO`. Ils peuvent être définis dans l’environnement du worker ou `.env` selon le service.

Après chaque changement de Compose, il faut recréer les services Airflow pour qu’ils reçoivent les nouvelles variables. Le DAG DataOps existant consulte l’API Airflow avec `AIRFLOW_API_URL`, `AIRFLOW_API_USERNAME` et `AIRFLOW_API_PASSWORD`.

Les migrations PostgreSQL et une promotion de modèle sont des étapes opératoires distinctes. La production nécessite une version Staging validée et une approbation explicite.
