# DATA-11 — Stockage quotidien des mesures

## Audit et décision

| Fonctionnalité | Fichier | Comportement constaté | État | Justification |
|---|---|---|---|---|
| Historique des mesures | `sql/init.sql`, `src/streaming/postgres_writer.py` | Persiste les mesures par capteur et horodatage | Réalisée | Écriture avec mise à jour sur identité Kafka |
| Anomalies | `src/streaming/postgres_writer.py` | Lie les règles aux mesures | Réalisée | Référence `measurement_id` et unicité par règle |
| Événements | `src/streaming/pipeline.py` | Publie les événements traités et rejetés | Réalisée | Publication après écriture PostgreSQL |
| Batch streaming | `airflow/dags/data06_streaming_pipeline.py` | Lance un lot Kafka chaque minute | Réalisée | Traite les messages disponibles |
| Entraînement quotidien | `airflow/dags/mlops_training_pipeline.py`, `src/mlops/pipeline.py` | Entraîne et journalise les modèles | Réalisée | Lit une fenêtre historique sans stocker les agrégats |
| Statistiques du tableau de bord | `src/dashboard/Overview.py` | Calcule des moyennes à la demande | Partielle | Fenêtre glissante et regroupement horaire |
| Agrégation quotidienne persistée | `sql/init.sql`, DAGs existants | Aucun stockage quotidien dédié | Absente | Les contrôles qualité enregistrent des résultats de contrôle |

Le cas B s’applique. DATA-11 ajoute un traitement indépendant.

## Fonctionnement

`src.batch.daily_air_quality` lit `air_quality_measurements` par `measured_at` en UTC, sur un intervalle fermé à gauche et ouvert à droite. Il groupe par capteur et écrit les résultats dans `daily_air_quality_aggregates`. Les moyennes ignorent les valeurs NULL, comme les minimums et maximums. Un indicateur entièrement manquant reste NULL. `measurement_count` compte les lignes de mesures et `anomaly_count` compte les règles enregistrées pour ces mesures, y compris plusieurs règles sur une même mesure. Les anomalies sans `measurement_id` sont exclues.

La clé primaire associe la date UTC au capteur. Chaque journée est remplacée dans une transaction PostgreSQL. Un verrou transactionnel par date sérialise les relances simultanées. Une erreur annule le remplacement et se propage à Airflow. Une journée vide ne contient aucune ligne agrégée. Les tables de mesures et d’anomalies sont uniquement lues.

Le DAG `data11_daily_air_quality` est planifié à minuit UTC pour la journée de début de l’intervalle Airflow. Il capture les offsets de fin du topic brut, attend leur validation par le groupe DATA-06, puis vérifie la présence de mesures récemment ingérées dans la fenêtre de sept jours. Il recalcule cette journée et les six précédentes. Chaque journée possède sa propre transaction. Une relance après un échec peut recalculer des journées déjà traitées.

```text
Instantané Kafka → Sensor offsets validés → Sensor mesures PostgreSQL
                 → Batch des 7 jours UTC → Agrégats PostgreSQL
```

DATA-06 traite au plus un lot par exécution et valide les offsets après les écritures PostgreSQL et les publications Kafka. Son succès Airflow ne garantit donc pas que le retard Kafka est résorbé. Le Sensor attend les offsets de l’instantané, pour le groupe `air-quality-data06-airflow`. Les messages arrivés après cet instantané seront pris en compte au passage suivant. Si un autre groupe exécute réellement DATA-06, aligner `DATA11_STREAMING_GROUP_ID` sur ce groupe dans l’environnement du worker. Les offsets doivent être conservés dans Kafka.

Les Sensors se vérifient toutes les 60 secondes en mode `reschedule` et échouent après une heure d’attente chacun. Une erreur de connexion est propagée. Un coordinateur Kafka temporairement indisponible entraîne une nouvelle vérification. Le Sensor PostgreSQL cherche des mesures dont `measured_at` appartient à la fenêtre de sept jours et dont `ingested_at` est postérieur ou égal au début de la journée cible UTC. Une fenêtre sans nouvelle mesure finit en timeout. Les anomalies tardives seules ou les corrections anciennes se traitent par backfill.

## Backfill historique

Le DAG manuel `data11_air_quality_backfill` crée une tâche par journée, bornes incluses. Il réutilise `aggregate_day` et le même verrou PostgreSQL que le batch quotidien. Il lit l’état actuel de la base sans attendre Kafka. Une tâche échouée peut être relancée dans la grille Airflow. Les périodes sont limitées à 1 000 jours par déclenchement.

Dans Airflow, activer le DAG puis choisir **Trigger DAG** et saisir une configuration JSON comme celle-ci.

```json
{"start_date": "2026-12-06", "end_date": "2026-12-17"}
```

Les logs de chaque tâche indiquent la date UTC et le nombre de lignes agrégées. Une journée sans mesure produit zéro ligne. Le verrou par date sérialise aussi les exécutions simultanées du DAG quotidien et du backfill.

## Installation et exécution

Appliquer une fois la migration additive à la base de qualité de l’air avant d’activer le DAG. Depuis la racine du dépôt, dans PowerShell, avec le service PostgreSQL de `infra` démarré.

```powershell
Get-Content -Raw sql/daily_air_quality_aggregates.sql | docker compose --env-file .env -f infra/docker-compose.yml exec -T postgres sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

Avec Python et les dépendances du projet installés, la configuration PostgreSQL provient de `.env` ou des variables d’environnement.

```powershell
.\.venv\Scripts\python.exe -m src.batch.daily_air_quality --date 2026-01-01
.\.venv\Scripts\python.exe -m src.batch.daily_air_quality --date 2026-01-01 --lookback-days 7
```

Sans `--date`, le programme traite la veille UTC. Les DAGs sont créés en pause selon la configuration Airflow existante. Après migration, activer `data11_daily_air_quality` dans Airflow. Le worker utilise `air_quality_postgres` et `air_quality_kafka`. Pour un test manuel, déclencher le DAG et consulter les logs de `capture_stream_snapshot`, `wait_for_stream`, `wait_for_measurements` et `aggregate_daily_measurements`. La date cible est celle de `data_interval_start`.

## Vérification PostgreSQL

Ouvrir `psql` dans la base de qualité de l’air, puis comparer les résultats aux mesures de la même journée.

```sql
SELECT * FROM daily_air_quality_aggregates
WHERE aggregate_date = DATE '2026-01-01'
ORDER BY sensor_id;

SELECT sensor_id, count(*), avg(pm2_5), min(pm2_5), max(pm2_5)
FROM air_quality_measurements
WHERE measured_at >= TIMESTAMPTZ '2026-01-01 00:00:00+00'
  AND measured_at < TIMESTAMPTZ '2026-01-02 00:00:00+00'
GROUP BY sensor_id ORDER BY sensor_id;
```

Relancer la commande pour la même date. Les valeurs restent identiques en l’absence de nouvelles données, hormis `calculated_at`.

## Tests

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests/unit/test_daily_air_quality.py
.\.venv\Scripts\python.exe -m pytest -q tests/unit/test_daily_orchestration.py
```

Les tests d’intégration sont activés avec `DATAOPS_TEST_POSTGRES_HOST` et `DATAOPS_TEST_POSTGRES_PASSWORD`. Les variables facultatives `DATAOPS_TEST_POSTGRES_PORT`, `DATAOPS_TEST_POSTGRES_USER` et `DATAOPS_TEST_POSTGRES_DB` suivent les conventions des tests existants. La base doit être `dataops_test` et l’utilisateur doit pouvoir créer un schéma temporaire.

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests/integration/test_daily_air_quality_integration.py
```

Les tests couvrent les statistiques, les limites UTC, les règles multiples, la journée vide, la relance, les données tardives, le rollback et la conservation des mesures.

Le test Kafka d’intégration utilise un broker jetable configuré par `DATAOPS_TEST_KAFKA_BOOTSTRAP`. Il crée et supprime un topic de test unique. Ne pas le pointer vers le broker du projet.

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests/integration/test_streaming_readiness_integration.py
```
