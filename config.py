"""
config.py  —  Central configuration for the Urban Pulse pipeline.
Fill in MINIO_ACCESS_KEY, MINIO_SECRET_KEY, and MONGO_URI before running.
"""

import os

# MinIO blob storage
MINIO_ENDPOINT   = "http://127.0.0.1:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
MINIO_BUCKET     = "diss-nyc-data"

# MongoDB Atlas
MONGO_URI = "mongodb+srv://<user>:<password>@<cluster>.mongodb.net/"
MONGO_DB  = "diss_nyc"

# Analysis window
TLC_MONTHS = ["2024-01", "2024-02", "2024-03"]
START_DATE = "2024-01-01"
END_DATE   = "2024-03-31"

# NYC coordinates (Open-Meteo)
NYC_LATITUDE  = 40.7128
NYC_LONGITUDE = -74.0060

# Public API endpoints
SOCRATA_ENDPOINT = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"
OPENMETEO_URL    = "https://archive-api.open-meteo.com/v1/archive"
TLC_BASE_URL     = "https://d37ci6vzurychx.cloudfront.net/trip-data"

# MongoDB collections
MONGO_COLLECTIONS = {
    "q1": "q1_borough_demand",
    "q2": "q2_complaint_lag",
    "q3": "q3_fare_surge",
}

# Local paths
BASE_DIR   = os.path.dirname(os.path.abspath(__file__))
TEMP_DIR   = os.path.join(BASE_DIR, "tmp")
CHARTS_DIR = os.path.join(BASE_DIR, "charts")


def create_dirs():
    for d in [TEMP_DIR, CHARTS_DIR]:
        os.makedirs(d, exist_ok=True)
