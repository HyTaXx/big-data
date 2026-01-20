from io import BytesIO
from pathlib import Path
import sys

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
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


def _to_float(value: object) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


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

ca_par_pays["ca_total"] = pd.to_numeric(ca_par_pays["ca_total"], errors="coerce")
ca_par_pays["volume"] = pd.to_numeric(ca_par_pays["volume"], errors="coerce")
ca_par_pays = ca_par_pays.sort_values("ca_total", ascending=False).reset_index(drop=True)
ca_par_pays["country_index"] = np.arange(1, len(ca_par_pays) + 1)
ca_par_pays["ca_rank"] = ca_par_pays["ca_total"].rank(method="dense")

volumes_par_periode["ca_total"] = pd.to_numeric(
    volumes_par_periode["ca_total"], errors="coerce"
)
volumes_par_periode["volume"] = pd.to_numeric(
    volumes_par_periode["volume"], errors="coerce"
)
volumes_par_periode["periode"] = pd.to_datetime(
    volumes_par_periode["periode"], errors="coerce"
)

croissance_mensuelle["ca_total"] = pd.to_numeric(
    croissance_mensuelle["ca_total"], errors="coerce"
)
croissance_mensuelle["taux_croissance_pct"] = pd.to_numeric(
    croissance_mensuelle["taux_croissance_pct"], errors="coerce"
)
croissance_mensuelle["mois_date"] = pd.to_datetime(
    croissance_mensuelle["mois"], format="%Y-%m", errors="coerce"
)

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
    croissance_mensuelle.sort_values("mois_date"),
    x="mois",
    y="taux_croissance_pct",
    markers=True,
    title="Taux de croissance mensuel (%)",
)
st.plotly_chart(fig_growth, use_container_width=True)

st.subheader("Distribution des montants")
st.dataframe(distribution_montant, use_container_width=True)

st.divider()
st.subheader("Exploration visuelle avancée (70+ graphiques)")

charts: list[tuple[str, go.Figure]] = []

charts.append(
    (
        "KPI - Total achats",
        go.Figure(
            go.Indicator(
                mode="number",
                value=_to_float(kpi_map.get("total_achats")),
                title={"text": "Total achats"},
            )
        ),
    )
)
charts.append(
    (
        "KPI - CA total",
        go.Figure(
            go.Indicator(
                mode="number",
                value=_to_float(kpi_map.get("ca_total")),
                title={"text": "CA total"},
            )
        ),
    )
)
charts.append(
    (
        "KPI - Panier moyen",
        go.Figure(
            go.Indicator(
                mode="number",
                value=_to_float(kpi_map.get("panier_moyen")),
                title={"text": "Panier moyen"},
            )
        ),
    )
)

melt_ca = ca_par_pays.melt(
    id_vars="country",
    value_vars=["ca_total", "volume"],
    var_name="metric",
    value_name="value",
)

charts.append(
    (
        "CA par pays (barres)",
        px.bar(ca_par_pays, x="country", y="ca_total", title="CA par pays"),
    )
)
charts.append(
    (
        "Volume par pays (barres)",
        px.bar(ca_par_pays, x="country", y="volume", title="Volume par pays"),
    )
)
charts.append(
    (
        "CA vs volume (groupé)",
        px.bar(melt_ca, x="country", y="value", color="metric", title="CA vs volume"),
    )
)
charts.append(
    (
        "Répartition CA (camembert)",
        px.pie(ca_par_pays, names="country", values="ca_total", title="CA par pays"),
    )
)
charts.append(
    (
        "CA par pays (treemap)",
        px.treemap(
            ca_par_pays, path=["country"], values="ca_total", title="CA treemap"
        ),
    )
)
charts.append(
    (
        "CA par pays (sunburst)",
        px.sunburst(
            ca_par_pays, path=["country"], values="ca_total", title="CA sunburst"
        ),
    )
)
charts.append(
    (
        "CA vs volume (scatter)",
        px.scatter(
            ca_par_pays,
            x="ca_total",
            y="volume",
            title="CA vs volume",
        ),
    )
)
charts.append(
    (
        "CA vs volume (bulles)",
        px.scatter(
            ca_par_pays,
            x="ca_total",
            y="volume",
            size="ca_total",
            color="country",
            title="Bulles CA vs volume",
        ),
    )
)
charts.append(
    (
        "CA par pays (horizontal)",
        px.bar(
            ca_par_pays,
            x="ca_total",
            y="country",
            orientation="h",
            title="CA par pays (horizontal)",
        ),
    )
)
charts.append(
    (
        "CA par pays (ligne)",
        px.line(
            ca_par_pays.sort_values("ca_total"),
            x="country",
            y="ca_total",
            title="CA par pays (ligne)",
        ),
    )
)

volumes_daily = volumes_par_periode[
    volumes_par_periode["periode_type"] == "jour"
].sort_values("periode")
volumes_weekly = volumes_par_periode[
    volumes_par_periode["periode_type"] == "semaine"
].sort_values("periode")
volumes_monthly = volumes_par_periode[
    volumes_par_periode["periode_type"] == "mois"
].sort_values("periode")

volumes_daily = volumes_daily.assign(ca_cum=volumes_daily["ca_total"].cumsum())
volumes_monthly = volumes_monthly.reset_index(drop=True)
volumes_monthly["periode_index"] = np.arange(1, len(volumes_monthly) + 1)

charts.append(
    (
        "CA journalier (ligne)",
        px.line(
            volumes_daily,
            x="periode",
            y="ca_total",
            title="CA journalier",
            markers=True,
        ),
    )
)
charts.append(
    (
        "Volume journalier (barres)",
        px.bar(
            volumes_daily,
            x="periode",
            y="volume",
            title="Volume journalier",
        ),
    )
)
charts.append(
    (
        "CA hebdomadaire (ligne)",
        px.line(
            volumes_weekly,
            x="periode",
            y="ca_total",
            title="CA hebdomadaire",
            markers=True,
        ),
    )
)
charts.append(
    (
        "Volume hebdomadaire (barres)",
        px.bar(
            volumes_weekly,
            x="periode",
            y="volume",
            title="Volume hebdomadaire",
        ),
    )
)
charts.append(
    (
        "CA mensuel (ligne)",
        px.line(
            volumes_monthly,
            x="periode",
            y="ca_total",
            title="CA mensuel",
            markers=True,
        ),
    )
)
charts.append(
    (
        "Volume mensuel (barres)",
        px.bar(
            volumes_monthly,
            x="periode",
            y="volume",
            title="Volume mensuel",
        ),
    )
)
charts.append(
    (
        "CA cumulé journalier",
        px.line(
            volumes_daily,
            x="periode",
            y="ca_cum",
            title="CA cumulé",
            markers=True,
        ),
    )
)
charts.append(
    (
        "CA mensuel (aire)",
        px.area(
            volumes_monthly,
            x="periode",
            y="ca_total",
            title="CA mensuel (aire)",
        ),
    )
)
charts.append(
    (
        "Volume vs CA (mensuel)",
        px.scatter(
            volumes_monthly,
            x="volume",
            y="ca_total",
            title="Volume vs CA mensuel",
        ),
    )
)
charts.append(
    (
        "Volume journalier (ligne)",
        px.line(
            volumes_daily,
            x="periode",
            y="volume",
            title="Volume journalier (ligne)",
            markers=True,
        ),
    )
)

croissance_sorted = croissance_mensuelle.sort_values("mois_date")
croissance_sorted = croissance_sorted.reset_index(drop=True)
croissance_sorted["mois_index"] = np.arange(1, len(croissance_sorted) + 1)

charts.append(
    (
        "CA mensuel (ligne)",
        px.line(croissance_sorted, x="mois", y="ca_total", title="CA mensuel"),
    )
)
charts.append(
    (
        "CA mensuel (barres)",
        px.bar(croissance_sorted, x="mois", y="ca_total", title="CA mensuel"),
    )
)
charts.append(
    (
        "Croissance (ligne)",
        px.line(
            croissance_sorted,
            x="mois",
            y="taux_croissance_pct",
            title="Croissance mensuelle",
        ),
    )
)
charts.append(
    (
        "Croissance (barres)",
        px.bar(
            croissance_sorted,
            x="mois",
            y="taux_croissance_pct",
            title="Croissance mensuelle",
        ),
    )
)
charts.append(
    (
        "CA vs croissance (scatter)",
        px.scatter(
            croissance_sorted,
            x="ca_total",
            y="taux_croissance_pct",
            title="CA vs croissance",
        ),
    )
)

charts.append(
    (
        "Croissance (ligne)",
        px.line(
            croissance_sorted,
            x="mois",
            y="taux_croissance_pct",
            title="Croissance mensuelle",
        ),
    )
)
charts.append(
    (
        "Croissance (barres)",
        px.bar(
            croissance_sorted,
            x="mois",
            y="taux_croissance_pct",
            title="Croissance mensuelle",
        ),
    )
)
charts.append(
    (
        "CA vs croissance (scatter)",
        px.scatter(
            croissance_sorted,
            x="ca_total",
            y="taux_croissance_pct",
            title="CA vs croissance",
        ),
    )
)

distribution_numeric = distribution_montant.copy()
distribution_numeric["valeur_num"] = pd.to_numeric(
    distribution_numeric["valeur"], errors="coerce"
)
distribution_numeric = distribution_numeric.dropna(subset=["valeur_num"])

charts.append(
    (
        "Distribution (barres)",
        px.bar(
            distribution_numeric,
            x="metrique",
            y="valeur_num",
            title="Distribution des montants (barres)",
        ),
    )
)
charts.append(
    (
        "Distribution (camembert)",
        px.pie(
            distribution_numeric,
            names="metrique",
            values="valeur_num",
            title="Distribution des montants (camembert)",
        ),
    )
)
charts.append(
    (
        "Distribution (ligne)",
        px.line(
            distribution_numeric,
            x="metrique",
            y="valeur_num",
            title="Distribution des montants (ligne)",
        ),
    )
)
charts.append(
    (
        "Distribution (scatter)",
        px.scatter(
            distribution_numeric,
            x="metrique",
            y="valeur_num",
            title="Distribution des montants (scatter)",
        ),
    )
)
charts.append(
    (
        "Distribution (horizontal)",
        px.bar(
            distribution_numeric,
            x="valeur_num",
            y="metrique",
            orientation="h",
            title="Distribution des montants (horizontal)",
        ),
    )
)

three_d_scatter = go.Figure(
    data=[
        go.Scatter3d(
            x=ca_par_pays["ca_total"],
            y=ca_par_pays["volume"],
            z=ca_par_pays["country_index"],
            mode="markers",
            marker=dict(
                size=8,
                color=ca_par_pays["ca_total"],
                colorscale="Turbo",
                opacity=0.85,
            ),
            text=ca_par_pays["country"],
        )
    ]
)
three_d_scatter.update_layout(
    title="3D - CA vs volume (néon)",
    scene=dict(
        xaxis_title="CA",
        yaxis_title="Volume",
        zaxis_title="Pays",
    ),
    template="plotly_dark",
)
charts.append(("3D - CA vs volume (néon)", three_d_scatter))

three_d_line = go.Figure(
    data=[
        go.Scatter3d(
            x=volumes_monthly["periode_index"],
            y=volumes_monthly["volume"],
            z=volumes_monthly["ca_total"],
            mode="lines+markers",
            line=dict(color="#7f5af0", width=6),
            marker=dict(size=4, color=volumes_monthly["ca_total"], colorscale="Plasma"),
        )
    ]
)
three_d_line.update_layout(
    title="3D - Trajectoire mensuelle",
    scene=dict(xaxis_title="Période", yaxis_title="Volume", zaxis_title="CA"),
    template="plotly_dark",
)
charts.append(("3D - Trajectoire mensuelle", three_d_line))

three_d_growth = go.Figure(
    data=[
        go.Scatter3d(
            x=croissance_sorted["mois_index"],
            y=croissance_sorted["ca_total"],
            z=croissance_sorted["taux_croissance_pct"],
            mode="markers",
            marker=dict(
                size=6,
                color=croissance_sorted["taux_croissance_pct"],
                colorscale="Viridis",
                opacity=0.8,
            ),
        )
    ]
)
three_d_growth.update_layout(
    title="3D - Croissance mensuelle",
    scene=dict(xaxis_title="Mois", yaxis_title="CA", zaxis_title="Croissance (%)"),
    template="plotly_dark",
)
charts.append(("3D - Croissance mensuelle", three_d_growth))

surface_source = ca_par_pays.head(10)
x_vals = surface_source["ca_total"].fillna(0).to_numpy()
y_vals = surface_source["volume"].fillna(0).to_numpy()
if len(x_vals) >= 2 and len(y_vals) >= 2:
    xx, yy = np.meshgrid(x_vals, y_vals)
    zz = (yy * xx) / max(xx.max() * yy.max(), 1)
    surface_fig = go.Figure(
        data=[
            go.Surface(
                x=xx,
                y=yy,
                z=zz,
                colorscale="Magma",
                showscale=False,
            )
        ]
    )
    surface_fig.update_layout(
        title="3D - Surface CA x Volume",
        scene=dict(xaxis_title="CA", yaxis_title="Volume", zaxis_title="Impact"),
        template="plotly_dark",
    )
    charts.append(("3D - Surface CA x Volume", surface_fig))

polar_fig = go.Figure(
    data=[
        go.Scatterpolar(
            r=ca_par_pays["ca_total"].fillna(0),
            theta=ca_par_pays["country"],
            fill="toself",
            line=dict(color="#00f5d4"),
        )
    ]
)
polar_fig.update_layout(title="Radar CA par pays", template="plotly_dark")
charts.append(("Radar CA par pays", polar_fig))

base_templates = {
    "Neon": "plotly_dark",
    "Studio": "plotly_white",
    "Glass": "plotly",
    "Minimal": "ggplot2",
}


def _add_thematic(title: str, fig_builder: callable) -> None:
    for label, template in base_templates.items():
        fig = fig_builder()
        fig.update_layout(title=f"{title} · {label}", template=template)
        charts.append((f"{title} · {label}", fig))


_add_thematic(
    "CA par pays",
    lambda: px.bar(ca_par_pays, x="country", y="ca_total", color="country"),
)
_add_thematic(
    "CA par pays (ligne)",
    lambda: px.line(ca_par_pays, x="country", y="ca_total"),
)
_add_thematic(
    "CA par pays (aire)",
    lambda: px.area(ca_par_pays, x="country", y="ca_total"),
)
_add_thematic(
    "Volume par pays",
    lambda: px.bar(ca_par_pays, x="country", y="volume", color="country"),
)
_add_thematic(
    "Volume par pays (ligne)",
    lambda: px.line(ca_par_pays, x="country", y="volume"),
)
_add_thematic(
    "CA mensuel",
    lambda: px.line(volumes_monthly, x="periode", y="ca_total", markers=True),
)
_add_thematic(
    "Volume mensuel",
    lambda: px.bar(volumes_monthly, x="periode", y="volume"),
)
_add_thematic(
    "Croissance mensuelle",
    lambda: px.line(croissance_sorted, x="mois", y="taux_croissance_pct"),
)
_add_thematic(
    "Distribution montants",
    lambda: px.bar(distribution_numeric, x="metrique", y="valeur_num"),
)
_add_thematic(
    "CA vs volume",
    lambda: px.scatter(
        ca_par_pays,
        x="ca_total",
        y="volume",
        size="ca_total",
        color="country",
    ),
)

for _, fig in charts:
    fig.update_layout(height=320)

for index in range(0, len(charts), 2):
    cols = st.columns(2)
    for offset, col in enumerate(cols):
        chart_index = index + offset
        if chart_index >= len(charts):
            break
        col.plotly_chart(charts[chart_index][1], use_container_width=True)
