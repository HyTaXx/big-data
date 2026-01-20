from io import BytesIO
from io import BytesIO
import os
import shutil
import tempfile

from prefect import flow, task
from pyspark.sql import DataFrame, functions as F

from config import BUCKET_BRONZE, BUCKET_SILVER, get_minio_client, get_spark_session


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


@task(name="load_bronze_data", retries=2)
def load_bronze_data(object_name: str) -> DataFrame:
    """
    Load a CSV file from the bronze layer.

    Args:
        object_name: Name of the object in MinIO bronze bucket.

    Returns:
        Loaded Spark DataFrame.
    """
    data = _download_minio_object(BUCKET_BRONZE, object_name)
    return _load_csv_to_spark(data, app_name=f"SilverLoad-{object_name}")


def _remove_outliers_iqr(df: DataFrame, numeric_columns: list[str]) -> DataFrame:
    for column in numeric_columns:
        if column not in df.columns:
            continue
        quantiles = df.approxQuantile(column, [0.25, 0.75], 0.01)
        if len(quantiles) < 2:
            continue
        q1, q3 = quantiles
        iqr = q3 - q1
        lower = q1 - 1.5 * iqr
        upper = q3 + 1.5 * iqr
        df = df.filter((F.col(column) >= lower) & (F.col(column) <= upper))
    return df


def _report_missing_values(df: DataFrame, dataset_name: str) -> None:
    missing = df.select(
        [F.count(F.when(F.col(col).isNull(), col)).alias(col) for col in df.columns]
    ).collect()[0]
    missing_counts = {key: int(value) for key, value in missing.asDict().items()}
    missing_columns = {key: value for key, value in missing_counts.items() if value > 0}
    if missing_columns:
        print(f"Missing values in {dataset_name}: {missing_columns}")


@task(name="clean_and_standardize", retries=2)
def clean_and_standardize(
    df: DataFrame,
    dataset_name: str,
    date_columns: list[str],
    numeric_columns: list[str],
    id_columns: list[str],
    required_columns: list[str],
) -> DataFrame:
    """
    Clean, standardize, and deduplicate the dataset.
    """
    _report_missing_values(df, dataset_name)

    df = df.dropna(subset=required_columns)

    for column in date_columns:
        if column not in df.columns:
            continue
        df = df.withColumn(column, F.to_date(F.col(column)))
        df = df.filter(F.col(column).isNotNull())

    for column in id_columns:
        if column not in df.columns:
            continue
        df = df.withColumn(column, F.col(column).cast("double"))
        df = df.filter(F.col(column).isNotNull())

    for column in numeric_columns:
        if column not in df.columns:
            continue
        df = df.withColumn(column, F.col(column).cast("double"))
        df = df.filter(F.col(column).isNotNull())

    df = _remove_outliers_iqr(df, numeric_columns)
    df = df.dropDuplicates()

    for column in date_columns:
        if column in df.columns:
            df = df.withColumn(column, F.date_format(F.col(column), "yyyy-MM-dd"))

    for column in id_columns:
        if column in df.columns:
            df = df.withColumn(column, F.col(column).cast("int"))

    return df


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


@task(name="save_to_silver", retries=2)
def save_to_silver(df: DataFrame, object_name: str) -> str:
    """
    Save a cleaned DataFrame to the silver bucket.
    """
    return _upload_dataframe(df, BUCKET_SILVER, object_name)


@flow(name="Silver Transformation Flow")
def silver_ingestion_flow() -> dict:
    """
    Transform bronze data into the silver layer.
    """
    clients_df = load_bronze_data("clients.csv")
    achats_df = load_bronze_data("achats.csv")

    clients_clean = clean_and_standardize(
        clients_df,
        dataset_name="clients",
        date_columns=["date_inscription"],
        numeric_columns=[],
        id_columns=["id_client"],
        required_columns=["id_client", "name", "email", "date_inscription", "country"],
    )

    achats_clean = clean_and_standardize(
        achats_df,
        dataset_name="achats",
        date_columns=["date_achat"],
        numeric_columns=["montant"],
        id_columns=["id_achat", "id_client"],
        required_columns=["id_achat", "id_client", "date_achat", "montant", "produit"],
    )

    silver_clients = save_to_silver(clients_clean, "clients.csv")
    silver_achats = save_to_silver(achats_clean, "achats.csv")

    return {"clients": silver_clients, "achats": silver_achats}


if __name__ == "__main__":
    result = silver_ingestion_flow()
    print(f"Silver transformation complete: {result}")
