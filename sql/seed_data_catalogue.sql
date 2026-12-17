INSERT INTO data_catalogue_objects (
    object_type, object_name, source_name, description,
    owner_name, update_frequency
)
VALUES
(
    'postgres_table', 'sensors',
    'Simulateur IoT / worker DATA-05',
    'Inventaire des capteurs, leurs coordonnées et leur statut.',
    'Equipe DataOps-MLOps',
    'À chaque événement valide traité par le worker.'
),
(
    'postgres_table', 'air_quality_measurements',
    'Topic raw_data / worker DATA-05',
    'Mesures de qualité de l’air enregistrées pour les capteurs.',
    'Equipe DataOps-MLOps',
    'À chaque événement valide traité par le worker.'
),
(
    'postgres_table', 'anomalies',
    'Règles DATA-05',
    'Anomalies détectées et enregistrées par les règles configurées.',
    'Equipe DataOps-MLOps',
    'Lorsqu’une règle configurée détecte une anomalie.'
),
(
    'postgres_table', 'model_predictions',
    'Aucun producteur configuré',
    'Prédictions de modèles; aucun composant actuel du dépôt ne remplit cette table.',
    'Equipe DataOps-MLOps',
    'Pas de mise à jour connue actuellement.'
),
(
    'kafka_topic', 'raw_data',
    'Simulateur IoT / producteur Kafka',
    'Événements bruts des capteurs.',
    'Equipe DataOps-MLOps',
    'Intervalle par défaut de 60 s entre les événements générés; publication par lot.'
),
(
    'kafka_topic', 'processed_data',
    'Worker DATA-05',
    'Événements valides après traitement.',
    'Equipe DataOps-MLOps',
    'Quand le worker traite les messages reçus.'
),
(
    'kafka_topic', 'anomalies',
    'Worker DATA-05',
    'Événements qui correspondent aux règles d’anomalie activées.',
    'Equipe DataOps-MLOps',
    'Lorsqu’une règle activée détecte une anomalie.'
),
(
    'kafka_topic', 'invalid_events',
    'Validation DATA-05',
    'Événements rejetés, avec leur motif de rejet.',
    'Equipe DataOps-MLOps',
    'Quand le worker rejette un événement.'
)
ON CONFLICT (object_type, object_name)
DO UPDATE SET
    source_name = EXCLUDED.source_name,
    description = EXCLUDED.description,
    owner_name = EXCLUDED.owner_name,
    update_frequency = EXCLUDED.update_frequency;

    INSERT INTO data_catalogue_fields (
    object_type, object_name, field_name, data_type,
    unit, description, is_nullable
)
SELECT
    'postgres_table',
    c.table_name,
    c.column_name,
    UPPER(c.data_type),
    NULL,
    'Champ ' || c.column_name || ' de la table ' || c.table_name,
    c.is_nullable = 'YES'
FROM information_schema.columns AS c
WHERE c.table_schema = 'public'
  AND c.table_name IN (
      'sensors',
      'air_quality_measurements',
      'anomalies',
      'model_predictions'
  )
ON CONFLICT (object_type, object_name, field_name)
DO UPDATE SET
    data_type = EXCLUDED.data_type,
    is_nullable = EXCLUDED.is_nullable;

UPDATE data_catalogue_fields
SET unit = 'degrés décimaux',
    description = 'Latitude du capteur.'
WHERE object_name = 'sensors' AND field_name = 'latitude';

UPDATE data_catalogue_fields
SET unit = 'degrés décimaux',
    description = 'Longitude du capteur.'
WHERE object_name = 'sensors' AND field_name = 'longitude';

UPDATE data_catalogue_fields
SET unit = 'µg/m³',
    description = 'Concentration mesurée.'
WHERE object_name = 'air_quality_measurements'
  AND field_name IN ('pm2_5', 'pm10', 'no2', 'o3');

UPDATE data_catalogue_fields
SET unit = '°C',
    description = 'Température mesurée.'
WHERE object_name = 'air_quality_measurements'
  AND field_name = 'temperature';

UPDATE data_catalogue_fields
SET unit = '%',
    description = 'Humidité relative mesurée.'
WHERE object_name = 'air_quality_measurements'
  AND field_name = 'humidity';