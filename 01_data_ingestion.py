"""
01_data_ingestion.py
Downloads all three source datasets and uploads them to MinIO blob storage.

Datasets:
    1. NYC TLC Yellow Taxi Trip Records  — Parquet via HTTP
    2. NYC 311 Service Requests          — JSON via Socrata SODA API
    3. Open-Meteo Historical Weather     — JSON via REST API

Usage:
    python 01_data_ingestion.py
"""

import os
import sys
import json
import time
import io
import requests
import boto3
from botocore.client import Config
from tqdm import tqdm

import config

config.create_dirs()

# Initialise MinIO S3 client
s3 = boto3.client(
    "s3",
    endpoint_url=config.MINIO_ENDPOINT,
    aws_access_key_id=config.MINIO_ACCESS_KEY,
    aws_secret_access_key=config.MINIO_SECRET_KEY,
    config=Config(signature_version="s3v4"),
    region_name="us-east-1",
)

existing = [b["Name"] for b in s3.list_buckets()["Buckets"]]
if config.MINIO_BUCKET not in existing:
    s3.create_bucket(Bucket=config.MINIO_BUCKET)

print("=" * 60)
print("  Urban Pulse — Step 1: Data Ingestion")
print("=" * 60)


def upload_file(local_path, key):
    size_mb = os.path.getsize(local_path) / (1024 ** 2)
    s3.upload_file(local_path, config.MINIO_BUCKET, key)
    print(f"  Uploaded: {key}  ({size_mb:.1f} MB)")


def upload_json(records, key):
    data = json.dumps(records, indent=2).encode("utf-8")
    s3.upload_fileobj(io.BytesIO(data), config.MINIO_BUCKET, key)
    print(f"  Uploaded: {key}  ({len(records):,} records)")


def already_in_minio(key):
    try:
        s3.head_object(Bucket=config.MINIO_BUCKET, Key=key)
        return True
    except Exception:
        return False


# ── Dataset 1: NYC TLC Yellow Taxi (Parquet) ─────────────────
print(f"\n[1/3] NYC TLC Yellow Taxi — {config.TLC_MONTHS}")

for month in config.TLC_MONTHS:
    filename = f"yellow_tripdata_{month}.parquet"
    key      = f"raw/tlc/{filename}"
    local    = os.path.join(config.TEMP_DIR, filename)

    if already_in_minio(key):
        print(f"  Skipped: {filename} (already in MinIO)")
        continue

    print(f"  Downloading {filename}...")
    resp = requests.get(f"{config.TLC_BASE_URL}/{filename}", stream=True, timeout=120)
    resp.raise_for_status()
    total = int(resp.headers.get("content-length", 0))

    with open(local, "wb") as f, tqdm(total=total, unit="B", unit_scale=True, leave=False) as bar:
        for chunk in resp.iter_content(8192):
            f.write(chunk)
            bar.update(len(chunk))

    upload_file(local, key)
    os.remove(local)


# ── Dataset 2: NYC 311 Service Requests (Socrata API) ────────
print("\n[2/3] NYC 311 Service Requests — Socrata API")

key_311 = "raw/311/nyc_311_jan_mar_2024.json"

if already_in_minio(key_311):
    print("  Skipped: 311 data already in MinIO")
else:
    MAX_RECORDS = 50000
    PAGE_SIZE   = 1000
    records     = []
    offset      = 0

    COLUMNS = (
        "unique_key,created_date,complaint_type,descriptor,"
        "borough,incident_zip,latitude,longitude,status,agency"
    )

    while len(records) < MAX_RECORDS:
        params = {
            "$where":  f"created_date >= '{config.START_DATE}T00:00:00' AND created_date <= '{config.END_DATE}T23:59:59'",
            "$select": COLUMNS,
            "$limit":  PAGE_SIZE,
            "$offset": offset,
            "$order":  "created_date ASC",
        }

        for attempt in range(3):
            try:
                resp = requests.get(config.SOCRATA_ENDPOINT, params=params, timeout=60)
                resp.raise_for_status()
                batch = resp.json()
                break
            except Exception:
                if attempt < 2:
                    time.sleep(2)
                else:
                    batch = []

        if not batch:
            break

        records.extend(batch)
        offset += PAGE_SIZE

        if offset % 20000 == 0:
            print(f"  Fetched {len(records):,} records...")

        time.sleep(0.2)

    print(f"  Total fetched: {len(records):,}")
    upload_json(records, key_311)


# ── Dataset 3: Open-Meteo Weather API ────────────────────────
print("\n[3/3] Open-Meteo Historical Weather API")

key_weather = "raw/weather/nyc_weather_hourly_jan_mar_2024.json"

if already_in_minio(key_weather):
    print("  Skipped: Weather data already in MinIO")
else:
    params = {
        "latitude":   config.NYC_LATITUDE,
        "longitude":  config.NYC_LONGITUDE,
        "start_date": config.START_DATE,
        "end_date":   config.END_DATE,
        "hourly":     "temperature_2m,precipitation,windspeed_10m,weathercode",
        "timezone":   "America/New_York",
        "timeformat": "iso8601",
    }

    resp = requests.get(config.OPENMETEO_URL, params=params, timeout=60)
    resp.raise_for_status()
    hourly = resp.json()["hourly"]
    n      = len(hourly["time"])

    weather = [
        {
            "datetime":         hourly["time"][i],
            "temperature_c":    hourly["temperature_2m"][i],
            "precipitation_mm": hourly["precipitation"][i],
            "windspeed_kmh":    hourly["windspeed_10m"][i],
            "weathercode":      hourly["weathercode"][i],
        }
        for i in range(n)
    ]

    print(f"  Fetched {len(weather):,} hourly observations")
    upload_json(weather, key_weather)


# ── Verification ──────────────────────────────────────────────
print("\n  MinIO bucket contents:")
print(f"  {'Object':<50} {'Size':>8}")
print(f"  {'-'*50} {'-'*8}")
total_mb = 0
for obj in s3.list_objects_v2(Bucket=config.MINIO_BUCKET).get("Contents", []):
    size_mb   = obj["Size"] / (1024 ** 2)
    total_mb += size_mb
    print(f"  {obj['Key']:<50} {size_mb:>6.1f} MB")
print(f"  {'TOTAL':<50} {total_mb:>6.1f} MB")

print("\n" + "=" * 60)
print("  Ingestion complete. Run: python 02_spark_processing.py")
print("=" * 60)
