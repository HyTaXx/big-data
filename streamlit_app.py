from io import BytesIO
from pathlib import Path
import sys

import pandas as pd
import plotly.express as px
import streamlit as st

FLOW_DIR = Path(__file__).resolve().parent / "flows"
sys.path.append(str(FLOW_DIR))

from config import BUCKET_GOLD, get_minio_client  # noqa: E402


@st.cache_data
def load_gold_csv(object_name: str) -> pd.DataFrame:
    client = get_minio_client()
    response = client.get_object(BUCKET_GOLD, object_name)
    data = response.read()
    response.close()
    response.release_conn()
    return pd.read_csv(BytesIO(data))


st.set_page_config(page_title="Big Data ELT Dashboard", layout="wide")
st.title("Big Data ELT - Vue d'ensemble")

try:
    kpis = load_gold_csv("kpis.csv")
    ca_par_pays = load_gold_csv("ca_par_pays.csv")
    volumes_par_periode = load_gold_csv("volumes_par_periode.csv")
    croissance_mensuelle = load_gold_csv("croissance_mensuelle.csv")
    distribution_montant = load_gold_csv("distribution_montant.csv")
except Exception as exc:
    st.error(
        "Impossible de charger les données gold. Lancez d'abord le pipeline Spark."
    )
    st.exception(exc)
    st.stop()

kpi_map = dict(zip(kpis["kpi"], kpis["valeur"]))
col1, col2, col3 = st.columns(3)
col1.metric("Total achats", kpi_map.get("total_achats", "-"))
col2.metric("CA total", kpi_map.get("ca_total", "-"))
col3.metric("Panier moyen", kpi_map.get("panier_moyen", "-"))

st.subheader("Chiffre d'affaires par pays")
fig_ca = px.bar(
    ca_par_pays,
    x="country",
    y="ca_total",
    color="volume",
    title="CA total et volume par pays",
)
st.plotly_chart(fig_ca, use_container_width=True)

st.subheader("Volumes par période")
periode_type = st.selectbox(
    "Granularité",
    options=sorted(volumes_par_periode["periode_type"].unique()),
)
filtered_volumes = volumes_par_periode[
    volumes_par_periode["periode_type"] == periode_type
]
fig_volume = px.line(
    filtered_volumes,
    x="periode",
    y="ca_total",
    markers=True,
    title=f"CA total par {periode_type}",
)
st.plotly_chart(fig_volume, use_container_width=True)

st.subheader("Croissance mensuelle")
fig_growth = px.line(
    croissance_mensuelle,
    x="mois",
    y="taux_croissance_pct",
    markers=True,
    title="Taux de croissance mensuel (%)",
)
st.plotly_chart(fig_growth, use_container_width=True)

st.subheader("Distribution des montants")
st.dataframe(distribution_montant, use_container_width=True)
