from __future__ import annotations

import os
from pathlib import Path


DB_URI = os.getenv(
    "PIPELINE_DB_URI",
    "postgresql://airflow:airflow@localhost:15432/airflow",
)
DATA_DIR = Path(os.getenv("PIPELINE_DATA_DIR", "/opt/airflow/data"))
BRONZE_DIR = DATA_DIR / "bronze"
TEMP_DIR = DATA_DIR / "temp"

DATASUS_PORTAL = os.getenv("DATASUS_PORTAL", "https://datasus.saude.gov.br")
CATALOG_ENDPOINT = f"{DATASUS_PORTAL}/wp-content/ftp.php"
DOWNLOAD_ENDPOINT = f"{DATASUS_PORTAL}/wp-content/download.php"
HTTP_TIMEOUT = int(os.getenv("DATASUS_HTTP_TIMEOUT", "240"))

