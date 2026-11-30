"""Upload files to the data lake (signs in as you locally, or as the pipeline's identity)."""
from azure.identity import DefaultAzureCredential
from azure.storage.blob import BlobServiceClient

STORAGE_ACCOUNT_URL = "https://jobtohiredlake26.blob.core.windows.net"
HISTORY_TABLES = {"dq_log"}  # these keep one file per run instead of being overwritten


def upload_layer(local_dir, container, names, run_id):
    """Upload <name>.parquet files from local_dir into the given container."""
    service = BlobServiceClient(STORAGE_ACCOUNT_URL, credential=DefaultAzureCredential())
    client = service.get_container_client(container)
    for name in names:
        local_path = local_dir / f"{name}.parquet"
        if name in HISTORY_TABLES:
            blob_path, overwrite = f"{name}/run_{run_id}.parquet", False
        else:
            blob_path, overwrite = f"{name}/{name}.parquet", True
        with open(local_path, "rb") as f:
            client.upload_blob(blob_path, f, overwrite=overwrite)
        print(f"Uploaded {container}/{blob_path}")