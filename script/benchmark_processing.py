from __future__ import annotations

from io import BytesIO
from pathlib import Path
import sys
import time

import pandas as pd

FLOW_DIR = Path(__file__).resolve().parents[1] / "flows"
sys.path.append(str(FLOW_DIR))

from config import BUCKET_BRONZE, get_minio_client  # noqa: E402
from gold_ingestion import (  # noqa: E402
    build_ca_par_pays,
    build_croissance_mensuelle,
    build_dimensions,
    build_distribution_stats,
    build_fact_table,
    build_kpis,
    build_time_aggregations,
)
from silver_ingestion import _download_minio_object, _load_csv_to_spark, clean_and_standardize  # noqa: E402


def load_bronze_pandas(object_name: str) -> pd.DataFrame:
    client = get_minio_client()
    response = client.get_object(BUCKET_BRONZE, object_name)
    data = response.read()
    response.close()
    response.release_conn()
    return pd.read_csv(BytesIO(data))


def remove_outliers_iqr(df: pd.DataFrame, numeric_columns: list[str]) -> pd.DataFrame:
    for column in numeric_columns:
        if column not in df.columns:
            continue
        values = df[column].dropna()
        if values.empty:
            continue
        q1 = values.quantile(0.25)
        q3 = values.quantile(0.75)
        iqr = q3 - q1
        lower = q1 - 1.5 * iqr
        upper = q3 + 1.5 * iqr
        mask = (df[column] >= lower) & (df[column] <= upper)
        df = df.loc[mask].copy()
    return df


def clean_and_standardize_pandas(
    df: pd.DataFrame,
    date_columns: list[str],
    numeric_columns: list[str],
    id_columns: list[str],
    required_columns: list[str],
) -> pd.DataFrame:
    df = df.copy()

    df = df.dropna(subset=required_columns)

    for column in date_columns:
        if column not in df.columns:
            continue
        df[column] = pd.to_datetime(df[column], errors="coerce")
    df = df.dropna(subset=date_columns)

    for column in id_columns:
        if column not in df.columns:
            continue
        df[column] = pd.to_numeric(df[column], errors="coerce")
    df = df.dropna(subset=id_columns)

    for column in numeric_columns:
        if column not in df.columns:
            continue
        df[column] = pd.to_numeric(df[column], errors="coerce")
    df = df.dropna(subset=numeric_columns)

    df = remove_outliers_iqr(df, numeric_columns)

    df = df.drop_duplicates()

    for column in date_columns:
        if column in df.columns:
            df[column] = df[column].dt.strftime("%Y-%m-%d")

    for column in id_columns:
        if column in df.columns:
            df[column] = df[column].astype(int)

    return df


def build_dimensions_pandas(clients_df: pd.DataFrame, achats_df: pd.DataFrame) -> dict:
    dim_clients = clients_df.copy()

    dim_produits = achats_df[["produit"]].drop_duplicates().reset_index(drop=True)
    dim_produits.insert(0, "id_produit", range(1, len(dim_produits) + 1))

    return {"clients": dim_clients, "produits": dim_produits}


def build_fact_table_pandas(achats_df: pd.DataFrame, dim_produits: pd.DataFrame) -> pd.DataFrame:
    achats_df = achats_df.copy()
    achats_df["date_achat"] = pd.to_datetime(achats_df["date_achat"], errors="coerce")

    fact = achats_df.merge(dim_produits, on="produit", how="left")
    fact = fact[["id_achat", "id_client", "id_produit", "date_achat", "montant"]]
    fact["date_achat"] = fact["date_achat"].dt.strftime("%Y-%m-%d")
    return fact


def build_kpis_pandas(achats_df: pd.DataFrame) -> pd.DataFrame:
    total_achats = len(achats_df)
    ca_total = achats_df["montant"].sum()
    panier_moyen = achats_df["montant"].mean()

    return pd.DataFrame(
        {
            "kpi": ["total_achats", "ca_total", "panier_moyen"],
            "valeur": [total_achats, round(ca_total, 2), round(panier_moyen, 2)],
        }
    )


def build_ca_par_pays_pandas(achats_df: pd.DataFrame, clients_df: pd.DataFrame) -> pd.DataFrame:
    merged = achats_df.merge(
        clients_df[["id_client", "country"]], on="id_client", how="left"
    )
    return (
        merged.groupby("country", as_index=False)
        .agg(ca_total=("montant", "sum"), volume=("id_achat", "count"))
        .sort_values("ca_total", ascending=False)
    )


def build_time_aggregations_pandas(achats_df: pd.DataFrame) -> pd.DataFrame:
    achats_df = achats_df.copy()
    achats_df["date_achat"] = pd.to_datetime(achats_df["date_achat"], errors="coerce")

    daily = (
        achats_df.groupby(achats_df["date_achat"].dt.date)
        .agg(volume=("id_achat", "count"), ca_total=("montant", "sum"))
        .reset_index()
        .rename(columns={"date_achat": "periode"})
    )
    daily["periode_type"] = "jour"
    daily["periode"] = pd.to_datetime(daily["periode"]).dt.strftime("%Y-%m-%d")

    weekly = (
        achats_df.groupby(achats_df["date_achat"].dt.to_period("W"))
        .agg(volume=("id_achat", "count"), ca_total=("montant", "sum"))
        .reset_index()
        .rename(columns={"date_achat": "periode"})
    )
    weekly["periode_type"] = "semaine"
    weekly["periode"] = weekly["periode"].dt.start_time.dt.strftime("%Y-%m-%d")

    monthly = (
        achats_df.groupby(achats_df["date_achat"].dt.to_period("M"))
        .agg(volume=("id_achat", "count"), ca_total=("montant", "sum"))
        .reset_index()
        .rename(columns={"date_achat": "periode"})
    )
    monthly["periode_type"] = "mois"
    monthly["periode"] = monthly["periode"].dt.start_time.dt.strftime("%Y-%m-%d")

    return pd.concat([daily, weekly, monthly], ignore_index=True)


def build_croissance_mensuelle_pandas(achats_df: pd.DataFrame) -> pd.DataFrame:
    achats_df = achats_df.copy()
    achats_df["date_achat"] = pd.to_datetime(achats_df["date_achat"], errors="coerce")

    monthly = (
        achats_df.groupby(achats_df["date_achat"].dt.to_period("M"))
        .agg(ca_total=("montant", "sum"))
        .reset_index()
        .rename(columns={"date_achat": "mois"})
        .sort_values("mois")
    )
    monthly["taux_croissance_pct"] = monthly["ca_total"].pct_change() * 100
    monthly["mois"] = monthly["mois"].dt.strftime("%Y-%m")
    monthly["ca_total"] = monthly["ca_total"].round(2)
    monthly["taux_croissance_pct"] = monthly["taux_croissance_pct"].round(2)
    return monthly


def build_distribution_stats_pandas(achats_df: pd.DataFrame) -> pd.DataFrame:
    stats = achats_df["montant"].describe(percentiles=[0.25, 0.5, 0.75])
    return stats.reset_index().rename(columns={"index": "metrique", "montant": "valeur"})


def run_pandas_pipeline() -> float:
    start = time.perf_counter()

    clients_df = load_bronze_pandas("clients.csv")
    achats_df = load_bronze_pandas("achats.csv")

    clients_clean = clean_and_standardize_pandas(
        clients_df,
        date_columns=["date_inscription"],
        numeric_columns=[],
        id_columns=["id_client"],
        required_columns=["id_client", "name", "email", "date_inscription", "country"],
    )

    achats_clean = clean_and_standardize_pandas(
        achats_df,
        date_columns=["date_achat"],
        numeric_columns=["montant"],
        id_columns=["id_achat", "id_client"],
        required_columns=["id_achat", "id_client", "date_achat", "montant", "produit"],
    )

    dimensions = build_dimensions_pandas(clients_clean, achats_clean)
    build_fact_table_pandas(achats_clean, dimensions["produits"])
    build_kpis_pandas(achats_clean)
    build_ca_par_pays_pandas(achats_clean, clients_clean)
    build_time_aggregations_pandas(achats_clean)
    build_croissance_mensuelle_pandas(achats_clean)
    build_distribution_stats_pandas(achats_clean)

    end = time.perf_counter()
    return end - start


def run_spark_pipeline() -> float:
    start = time.perf_counter()

    clients_df = _load_csv_to_spark(
        _download_minio_object(BUCKET_BRONZE, "clients.csv"),
        app_name="BenchmarkSpark-Clients",
    )
    achats_df = _load_csv_to_spark(
        _download_minio_object(BUCKET_BRONZE, "achats.csv"),
        app_name="BenchmarkSpark-Achats",
    )

    clients_clean = clean_and_standardize.fn(
        clients_df,
        dataset_name="clients",
        date_columns=["date_inscription"],
        numeric_columns=[],
        id_columns=["id_client"],
        required_columns=["id_client", "name", "email", "date_inscription", "country"],
    )

    achats_clean = clean_and_standardize.fn(
        achats_df,
        dataset_name="achats",
        date_columns=["date_achat"],
        numeric_columns=["montant"],
        id_columns=["id_achat", "id_client"],
        required_columns=["id_achat", "id_client", "date_achat", "montant", "produit"],
    )

    dimensions = build_dimensions.fn(clients_clean, achats_clean)
    fact_achats = build_fact_table.fn(achats_clean, dimensions["produits"])
    kpis = build_kpis.fn(achats_clean)
    ca_par_pays = build_ca_par_pays.fn(achats_clean, clients_clean)
    volumes_par_periode = build_time_aggregations.fn(achats_clean)
    croissance_mensuelle = build_croissance_mensuelle.fn(achats_clean)
    distribution_stats = build_distribution_stats.fn(achats_clean)

    outputs = [
        clients_clean,
        achats_clean,
        dimensions["clients"],
        dimensions["produits"],
        fact_achats,
        kpis,
        ca_par_pays,
        volumes_par_periode,
        croissance_mensuelle,
        distribution_stats,
    ]
    for output in outputs:
        output.count()

    end = time.perf_counter()
    return end - start


if __name__ == "__main__":
    pandas_time = run_pandas_pipeline()
    spark_time = run_spark_pipeline()

    print(f"Pandas processing time: {pandas_time:.2f}s")
    print(f"Spark processing time: {spark_time:.2f}s")
