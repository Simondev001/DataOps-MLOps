import pandas as pd
import streamlit as st

from src.dashboard.db import connect_read_only
from src.dashboard.governance import show_lineage


st.set_page_config(page_title="Catalogue de données", layout="wide")
st.title("Catalogue de données")
st.caption("Recherche dans les tables, topics et champs documentés.")
with st.expander("Data Lineage"):
    show_lineage()


@st.cache_data(ttl=30)
def load_catalogue() -> pd.DataFrame:
    query = """
        SELECT
            o.object_type,
            o.object_name,
            o.source_name,
            o.description AS object_description,
            o.owner_name,
            o.update_frequency,
            o.updated_at AS object_updated_at,
            o.synced_at AS last_synced_at,
            f.field_name,
            f.data_type,
            f.unit,
            f.description AS field_description,
            f.is_nullable,
            f.updated_at AS field_updated_at
        FROM data_catalogue_objects AS o
        LEFT JOIN data_catalogue_fields AS f
          USING (object_type, object_name)
        ORDER BY o.object_type, o.object_name, f.field_name
    """

    with connect_read_only() as connection:
        with connection.cursor() as cursor:
            cursor.execute(query)
            rows = cursor.fetchall()
            columns = [column.name for column in cursor.description]

    return pd.DataFrame(rows, columns=columns)


try:
    catalogue = load_catalogue()
except Exception as exc:
    st.error("Impossible de lire le catalogue dans PostgreSQL.")
    st.caption(f"Détail technique : {exc}")
    st.stop()

if catalogue.empty:
    st.info("Le catalogue ne contient aucune source.")
    st.stop()

search_text = st.text_input("Rechercher une table, un topic ou un champ")

type_label = st.selectbox(
    "Type de source",
    ["Toutes", "Tables PostgreSQL", "Topics Kafka", "DAG Airflow", "Versions MLflow", "Runs MLflow"],
)

filtered = catalogue.copy()

if type_label == "Tables PostgreSQL":
    filtered = filtered[filtered["object_type"] == "postgres_table"]
elif type_label == "Topics Kafka":
    filtered = filtered[filtered["object_type"] == "kafka_topic"]
elif type_label in {"DAG Airflow", "Versions MLflow", "Runs MLflow"}:
    kind = {"DAG Airflow": "airflow_dag", "Versions MLflow": "mlflow_version", "Runs MLflow": "mlflow_run"}[type_label]
    filtered = filtered[filtered["object_type"] == kind]

if search_text:
    search_columns = [
        "object_name",
        "source_name",
        "object_description",
        "field_name",
        "field_description",
        "unit",
    ]
    searchable = filtered[search_columns].fillna("").astype(str)
    matches = searchable.apply(
        lambda column: column.str.contains(
            search_text,
            case=False,
            regex=False,
        )
    ).any(axis=1)
    filtered = filtered[matches]

if filtered.empty:
    st.info("Aucun résultat pour cette recherche.")
    st.stop()

objects = (
    filtered.drop_duplicates(subset=["object_type", "object_name"])
    .sort_values(["object_type", "object_name"])
    .reset_index(drop=True)
)

st.subheader("Sources documentées")
st.caption(f"{len(objects)} source(s) trouvée(s).")

sources_view = objects[
    [
        "object_name",
        "object_type",
        "source_name",
        "object_description",
        "owner_name",
        "update_frequency",
        "last_synced_at",
    ]
].rename(
    columns={
        "object_name": "Nom",
        "object_type": "Type",
        "source_name": "Source",
        "object_description": "Description",
        "owner_name": "Responsable",
        "update_frequency": "Fréquence",
        "last_synced_at": "Dernière synchronisation",
    }
)

st.dataframe(
    sources_view,
    width="stretch",
    hide_index=True,
    column_config={
        "Description": st.column_config.TextColumn(
            "Description",
            width="large",
        ),
    },
    alt="Tableau des sources documentées dans le catalogue",
)

selected_index = st.selectbox(
    "Choisir une source pour voir ses champs",
    options=range(len(objects)),
    format_func=lambda index: (
        f"{objects.iloc[index]['object_name']} "
        f"— {objects.iloc[index]['object_type']}"
    ),
)

selected_source = objects.iloc[selected_index]
st.subheader(f"Champs documentés — {selected_source['object_name']}")

item_fields = filtered[
    (filtered["object_type"] == selected_source["object_type"])
    & (filtered["object_name"] == selected_source["object_name"])
]
item_fields = item_fields[item_fields["field_name"].notna()]

if item_fields.empty:
    st.info(
        "Les topics Kafka sont répertoriés; leurs détails de messages "
        "sont décrits dans docs/data_catalogue.md."
    )
else:
    fields_view = item_fields[
        [
            "field_name",
            "data_type",
            "unit",
            "field_description",
            "is_nullable",
        ]
    ].rename(
        columns={
            "field_name": "Champ",
            "data_type": "Type",
            "unit": "Unité",
            "field_description": "Description",
            "is_nullable": "Nullable",
        }
    )
    st.dataframe(
        fields_view,
        width="stretch",
        hide_index=True,
        alt=f"Champs documentés pour {selected_source['object_name']}",
    )
