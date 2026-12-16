# DATA-09-01 — Inventaire des tables, champs et sources

Ce document recense les tables PostgreSQL et les topics Kafka présents dans le projet. Il précise les unités, les sources et la fréquence de mise à jour connue. Les fréquences dépendent de l’exécution des producteurs et du worker : le projet ne garantit pas une cadence automatique fixe.

## 1. Tables PostgreSQL

Le schéma initial est défini dans `sql/init.sql`.

| Table | Colonnes | Unités et remarques |
|---|---|---|
| `sensors` | `sensor_id` (clé primaire), `latitude`, `longitude`, `status`, `created_at` | Latitude et longitude en degrés décimaux. `status` vaut `active` ou `inactive`. `created_at` est une date avec fuseau horaire. |
| `air_quality_measurements` | `measurement_id` (clé primaire), `sensor_id` (clé étrangère), `measured_at`, `pm2_5`, `pm10`, `no2`, `o3`, `temperature`, `humidity`, `ingested_at` | PM2.5, PM10, NO₂ et O₃ en µg/m³; température en °C; humidité en %. Les mesures peuvent être NULL. Les dates sont avec fuseau horaire. |
| `anomalies` | `anomaly_id` (clé primaire), `sensor_id` (clé étrangère), `measurement_id` (clé étrangère, nullable), `detected_at`, `rule_code`, `description`, `severity` | `severity` vaut `low`, `medium`, `high` ou `critical`. `detected_at` est une date avec fuseau horaire. |
| `model_predictions` | `prediction_id` (clé primaire), `sensor_id` (clé étrangère), `measurement_id` (clé étrangère, nullable), `predicted_at`, `target_at`, `model_name`, `model_version`, `prediction`, `anomaly_score` | `prediction` est au format JSONB. Le schéma ne précise pas les unités des prédictions ni la définition de `anomaly_score`. |

### Colonnes ajoutées par le worker DATA-05

Le worker ajoute ou complète certaines colonnes au démarrage avec `ensure_database_schema()` dans `src/streaming/postgres_writer.py` :

- `sensors.latitude`, `sensors.longitude`, `sensors.status` et `sensors.last_observed_at` : coordonnées, état et date de la dernière observation du capteur.
- `air_quality_measurements.source_topic`, `source_partition` et `source_offset` : identité du message Kafka d’origine.
- `air_quality_measurements.pm2_5`, `pm10`, `no2`, `o3`, `temperature`, `humidity` et `ingested_at` : mesures et date d’insertion, si ces colonnes sont absentes.
- Une contrainte d’unicité sur `(source_topic, source_partition, source_offset)` identifie chaque message source et permet un enregistrement idempotent des mesures.

Ces colonnes et cette contrainte ne figurent pas toutes dans la définition initiale de `sql/init.sql`.


## 2. Sources des données et fréquence

| Données | Source et traitement | Fréquence connue |
|---|---|---|
| Capteurs et mesures brutes | Le simulateur de `src/ingestion/sensor_generator.py` génère les événements. `src/streaming/kafka_producer.py` les publie dans `raw_data`. | Par défaut, la CLI génère 10 événements par capteur, espacés de 60 secondes dans leurs horodatages. La publication est un lot ponctuel; il n’y a pas de relancement automatique configuré. |
| Mesures enregistrées dans PostgreSQL | Le worker `src/streaming/pipeline.py` consomme `raw_data`, valide les événements et écrit les événements valides dans `sensors` et `air_quality_measurements`. | À mesure que les messages arrivent et que le worker les traite. Ce n’est pas une fréquence garantie. |
| Anomalies | Le worker applique les règles définies dans `DATAOPS_ANOMALY_RULES_JSON` et écrit les anomalies correspondantes dans la table `anomalies`. | Seulement lorsqu’une règle configurée détecte une anomalie. Aucune règle métier n’est activée par défaut. |
| Flux SSE de l’API | `src/ingestion/sensor_api.py` expose un flux d’événements; son intervalle par défaut est d’une seconde. | Une seconde par défaut, mais ce flux n’est pas directement relié à Kafka ou PostgreSQL dans le code actuel. |

Les horodatages des mesures simulées correspondent à `measured_at`. `ingested_at` est la date d’insertion dans PostgreSQL.

## 3. Topics Kafka

Les noms par défaut sont définis dans `src/streaming/config.py`. Ils peuvent être remplacés par les variables `KAFKA_TOPIC_*` du fichier `.env`.

| Topic | Contenu | Utilisation |
|---|---|---|
| `raw_data` | Événements IoT bruts : capteur, horodatage, coordonnées, mesures et statut. | Entrée du worker DATA-05. |
| `processed_data` | Événements valides aplatis et traités par le worker. | Sortie du traitement DATA-05. |
| `anomalies` | Événements correspondant aux règles d’anomalie DATA-05. | Sortie si une règle configurée détecte une anomalie. |
| `invalid_events` | Événements rejetés avec leur motif de rejet. | Sortie de validation; ces événements ne sont pas enregistrés dans une table PostgreSQL par le code actuel. |

Les topics Kafka ne sont pas lus directement par le dashboard. Pour être visibles dans le dashboard, les mesures doivent avoir été traitées et enregistrées dans PostgreSQL.

## 4. Données consultables dans les dashboards

- **Disponibles :** capteurs de `sensors` et mesures enregistrées dans `air_quality_measurements`.
- **Conditionnelles :** anomalies de `anomalies`, seulement si des règles DATA-05 sont configurées et déclenchées.
- **Pas garanties :** prédictions de `model_predictions`. La table existe, mais aucun composant actuel du projet ne l’alimente.
- **Kafka uniquement :** événements bruts, traités ou invalides tant qu’ils ne sont pas enregistrés dans PostgreSQL.
- **Airflow et MLflow :** le schéma et la configuration actuels ne fournissent pas d’indicateurs consultables pour ces services.

## 5. Conclusion

Le dashboard de qualité de l’air peut s’appuyer sur `sensors` et `air_quality_measurements`. Les unités des mesures sont connues. La cadence dépend de l’envoi des événements et du traitement par le worker; le projet ne fixe pas de fréquence automatique garantie.