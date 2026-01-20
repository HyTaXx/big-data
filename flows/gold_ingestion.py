from io import BytesIO
from io import BytesIO
import os
import shutil
import tempfile

from prefect import flow, task
from pyspark.sql import DataFrame, Window, functions as F

from config import BUCKET_GOLD, BUCKET_SILVER, get_minio_client, get_spark_session


def _download_minio_object(bucket: str, object_name: str) -> bytes:
    client = get_minio_client()
    response = client.get_object(bucket, object_name)
    data = response.read()
    response.close()
    response.release_conn()
    return data


def _load_csv_to_spark(data: bytes, app_name: str) -> DataFrame:
    spark = get_spark_session(app_name)
    handle, temp_path = tempfile.mkstemp(suffix=".csv")
    try:
        with os.fdopen(handle, "wb") as temp_file:
            temp_file.write(data)
        df = spark.read.csv(temp_path, header=True, inferSchema=True)
        df.cache()
        df.count()
        return df
    finally:
        if os.path.exists(temp_path):
            os.remove(temp_path)


@task(name="load_silver_data", retries=2)
def load_silver_data(object_name: str) -> DataFrame:
    """
    Load a CSV file from the silver layer.
    """
    data = _download_minio_object(BUCKET_SILVER, object_name)
    return _load_csv_to_spark(data, app_name=f"GoldLoad-{object_name}")


@task(name="build_dimensions", retries=2)
def build_dimensions(clients_df: DataFrame, achats_df: DataFrame) -> dict:
    dim_clients = clients_df

    window = Window.orderBy("produit")
    dim_produits = (
        achats_df.select("produit")
        .distinct()
        .withColumn("id_produit", F.row_number().over(window))
        .select("id_produit", "produit")
    )

    return {"clients": dim_clients, "produits": dim_produits}


@task(name="build_fact_table", retries=2)
def build_fact_table(achats_df: DataFrame, dim_produits: DataFrame) -> DataFrame:
    achats_df = achats_df.withColumn("date_achat", F.to_date(F.col("date_achat")))

    fact = achats_df.join(dim_produits, on="produit", how="left")
    return fact.select(
        "id_achat",
        "id_client",
        "id_produit",
        F.date_format(F.col("date_achat"), "yyyy-MM-dd").alias("date_achat"),
        "montant",
    )


@task(name="build_kpis", retries=2)
def build_kpis(achats_df: DataFrame) -> DataFrame:
    metrics = achats_df.agg(
        F.count("*").alias("total_achats"),
        F.round(F.sum("montant"), 2).alias("ca_total"),
        F.round(F.avg("montant"), 2).alias("panier_moyen"),
    )

    return metrics.selectExpr(
        "stack(3, 'total_achats', cast(total_achats as double), 'ca_total', "
        "ca_total, 'panier_moyen', panier_moyen) as (kpi, valeur)"
    )


@task(name="build_ca_par_pays", retries=2)
def build_ca_par_pays(achats_df: DataFrame, clients_df: DataFrame) -> DataFrame:
    merged = achats_df.join(
        clients_df.select("id_client", "country"), on="id_client", how="left"
    )
    return (
        merged.groupBy("country")
        .agg(
            F.round(F.sum("montant"), 2).alias("ca_total"),
            F.count("id_achat").alias("volume"),
        )
        .orderBy(F.col("ca_total").desc())
    )


@task(name="build_time_aggregations", retries=2)
def build_time_aggregations(achats_df: DataFrame) -> DataFrame:
    achats_df = achats_df.withColumn("date_achat", F.to_date(F.col("date_achat")))

    daily = (
        achats_df.groupBy(F.date_format("date_achat", "yyyy-MM-dd").alias("periode"))
        .agg(
            F.count("id_achat").alias("volume"),
            F.round(F.sum("montant"), 2).alias("ca_total"),
        )
        .withColumn("periode_type", F.lit("jour"))
    )

    weekly = (
        achats_df.groupBy(F.date_trunc("week", "date_achat").alias("periode_date"))
        .agg(
            F.count("id_achat").alias("volume"),
            F.round(F.sum("montant"), 2).alias("ca_total"),
        )
        .withColumn("periode", F.date_format("periode_date", "yyyy-MM-dd"))
        .withColumn("periode_type", F.lit("semaine"))
        .select("periode", "periode_type", "volume", "ca_total")
    )

    monthly = (
        achats_df.groupBy(F.date_trunc("month", "date_achat").alias("periode_date"))
        .agg(
            F.count("id_achat").alias("volume"),
            F.round(F.sum("montant"), 2).alias("ca_total"),
        )
        .withColumn("periode", F.date_format("periode_date", "yyyy-MM-dd"))
        .withColumn("periode_type", F.lit("mois"))
        .select("periode", "periode_type", "volume", "ca_total")
    )

    return daily.select("periode", "periode_type", "volume", "ca_total").unionByName(
        weekly
    ).unionByName(monthly)


@task(name="build_croissance_mensuelle", retries=2)
def build_croissance_mensuelle(achats_df: DataFrame) -> DataFrame:
    achats_df = achats_df.withColumn("date_achat", F.to_date(F.col("date_achat")))

    monthly = (
        achats_df.groupBy(F.date_trunc("month", "date_achat").alias("mois_date"))
        .agg(F.round(F.sum("montant"), 2).alias("ca_total"))
        .orderBy("mois_date")
    )

    window = Window.orderBy("mois_date")
    monthly = monthly.withColumn("prev_ca", F.lag("ca_total").over(window))
    monthly = monthly.withColumn(
        "taux_croissance_pct",
        F.round(((F.col("ca_total") - F.col("prev_ca")) / F.col("prev_ca")) * 100, 2),
    )

    return (
        monthly.withColumn("mois", F.date_format("mois_date", "yyyy-MM"))
        .drop("mois_date", "prev_ca")
        .select("mois", "ca_total", "taux_croissance_pct")
    )


@task(name="build_distribution_stats", retries=2)
def build_distribution_stats(achats_df: DataFrame) -> DataFrame:
    return (
        achats_df.select("montant")
        .describe()
        .withColumnRenamed("summary", "metrique")
        .withColumnRenamed("montant", "valeur")
    )


def _upload_dataframe(df: DataFrame, bucket: str, object_name: str) -> str:
    client = get_minio_client()

    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)

    temp_dir = tempfile.mkdtemp(prefix="spark_export_")
    try:
        df.coalesce(1).write.mode("overwrite").option("header", True).csv(temp_dir)
        part_file = next(
            file_name
            for file_name in os.listdir(temp_dir)
            if file_name.startswith("part-") and file_name.endswith(".csv")
        )
        part_path = os.path.join(temp_dir, part_file)
        with open(part_path, "rb") as file_handler:
            data = file_handler.read()
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)

    client.put_object(
        bucket,
        object_name,
        BytesIO(data),
        length=len(data),
        content_type="text/csv",
    )
    print(f"Saved {object_name} to {bucket}")
    return object_name


@task(name="save_to_gold", retries=2)
def save_to_gold(df: DataFrame, object_name: str) -> str:
    return _upload_dataframe(df, BUCKET_GOLD, object_name)


@flow(name="Gold Aggregation Flow")
def gold_ingestion_flow() -> dict:
    """
    Aggregate silver data into gold business tables.
    """
    clients_df = load_silver_data("clients.csv")
    achats_df = load_silver_data("achats.csv")

    dimensions = build_dimensions(clients_df, achats_df)
    fact_achats = build_fact_table(achats_df, dimensions["produits"])

    kpis = build_kpis(achats_df)
    ca_par_pays = build_ca_par_pays(achats_df, clients_df)
    volumes_par_periode = build_time_aggregations(achats_df)
    croissance_mensuelle = build_croissance_mensuelle(achats_df)
    distribution_stats = build_distribution_stats(achats_df)

    gold_outputs = {
        "dim_clients": save_to_gold(dimensions["clients"], "dim_clients.csv"),
        "dim_produits": save_to_gold(dimensions["produits"], "dim_produits.csv"),
        "fact_achats": save_to_gold(fact_achats, "fact_achats.csv"),
        "kpis": save_to_gold(kpis, "kpis.csv"),
        "ca_par_pays": save_to_gold(ca_par_pays, "ca_par_pays.csv"),
        "volumes_par_periode": save_to_gold(
            volumes_par_periode, "volumes_par_periode.csv"
        ),
        "croissance_mensuelle": save_to_gold(
            croissance_mensuelle, "croissance_mensuelle.csv"
        ),
        "distribution_montant": save_to_gold(
            distribution_stats, "distribution_montant.csv"
        ),
    }

    return gold_outputs


if __name__ == "__main__":
    result = gold_ingestion_flow()
    print(f"Gold aggregation complete: {result}")
