import os
import sys
from pathlib import Path

from azure.identity import DefaultAzureCredential
from azure.storage.blob import BlobServiceClient
from pyspark.sql import SparkSession

STORAGE_ACCOUNT_URL = "https://jobtohiredlake26.blob.core.windows.net"
BRONZE_CONTAINER = "bronze"
BRONZE_PREFIX = "survey_responses/"
LOCAL_DIR = Path(__file__).parent / "_data"


def download_latest_bronze():
    """Find the newest raw snapshot in bronze and download it locally."""
    service = BlobServiceClient(STORAGE_ACCOUNT_URL, credential=DefaultAzureCredential())
    container = service.get_container_client(BRONZE_CONTAINER)
    csv_files = [
        b.name
        for b in container.list_blobs(name_starts_with=BRONZE_PREFIX)
        if b.name.endswith(".csv")
    ]
    latest = max(csv_files)  # names contain timestamps, so the max is the newest
    LOCAL_DIR.mkdir(exist_ok=True)
    local_path = LOCAL_DIR / "bronze_latest.csv"
    with open(local_path, "wb") as f:
        f.write(container.download_blob(latest).readall())
    return latest, local_path


def get_spark():
    """Start a local Spark session that uses this exact Python for its workers."""
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    spark = (
        SparkSession.builder.master("local[*]")
        .appName("jobtohired-pipeline")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


if __name__ == "__main__":
    blob_name, path = download_latest_bronze()
    print("Latest bronze file:", blob_name)
    spark = get_spark()
    df = spark.read.csv(str(path), header=True, multiLine=True, escape='"')
    print("Rows:", df.count())
    print("Columns:", len(df.columns))
    for i, name in enumerate(df.columns):
        print(i, name)
    spark.stop()