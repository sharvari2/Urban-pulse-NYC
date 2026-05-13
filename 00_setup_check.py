"""
00_setup_check.py
Verifies that all dependencies and services are ready
before running the pipeline. Run this first.
"""

import sys
import subprocess
import importlib
import os
import urllib.request

OK   = "\033[92m[OK]  \033[0m"
FAIL = "\033[91m[FAIL]\033[0m"
WARN = "\033[93m[WARN]\033[0m"
INFO = "\033[94m[INFO]\033[0m"

print("=" * 55)
print("  Urban Pulse — Environment Check")
print("=" * 55)

all_passed = True


def check(label, passed, hint=""):
    global all_passed
    status = OK if passed else FAIL
    print(f"  {status} {label}")
    if not passed and hint:
        print(f"         {hint}")
    if not passed:
        all_passed = False


# Python version
major, minor = sys.version_info[:2]
check(
    f"Python {major}.{minor}",
    major == 3 and minor >= 8,
    "Download from https://www.python.org/downloads/"
)

# Java
try:
    result = subprocess.run(["java", "-version"], capture_output=True, text=True)
    version = result.stderr.splitlines()[0] if result.stderr else result.stdout
    check(f"Java — {version.strip()}", True)
except FileNotFoundError:
    check("Java", False, "Install Java 11: https://adoptium.net/temurin/releases/?version=11")

# JAVA_HOME
java_home = os.environ.get("JAVA_HOME", "")
check("JAVA_HOME", bool(java_home), r"$env:JAVA_HOME = 'C:\Program Files\Eclipse Adoptium\jdk-11.x.x-hotspot'")

# HADOOP_HOME and winutils
hadoop_home = os.environ.get("HADOOP_HOME", "")
if hadoop_home:
    winutils = os.path.join(hadoop_home, "bin", "winutils.exe")
    check("winutils.exe", os.path.exists(winutils), f"Download winutils.exe to {hadoop_home}\\bin\\")
else:
    check("HADOOP_HOME", False, r"$env:HADOOP_HOME = 'C:\hadoop'")

# Python packages
packages = ["pyspark", "pymongo", "requests", "pandas", "matplotlib", "seaborn", "tqdm", "numpy", "boto3"]
for pkg in packages:
    try:
        importlib.import_module(pkg)
        check(pkg, True)
    except ImportError:
        check(pkg, False, f"pip install {pkg}")

# MinIO
try:
    urllib.request.urlopen("http://127.0.0.1:9000/minio/health/live", timeout=3)
    check("MinIO running", True)
except Exception:
    check("MinIO running", False, r"C:\minio\minio.exe server C:\minio\data --console-address "":9001""")

# MongoDB
try:
    import config
    from pymongo import MongoClient
    client = MongoClient(config.MONGO_URI, serverSelectionTimeoutMS=5000)
    client.server_info()
    check("MongoDB Atlas", True)
    client.close()
except Exception as e:
    check("MongoDB Atlas", False, f"Check MONGO_URI in config.py — {e}")

# MinIO bucket
try:
    import boto3
    from botocore.client import Config
    s3 = boto3.client(
        "s3",
        endpoint_url=config.MINIO_ENDPOINT,
        aws_access_key_id=config.MINIO_ACCESS_KEY,
        aws_secret_access_key=config.MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
    )
    buckets = [b["Name"] for b in s3.list_buckets()["Buckets"]]
    if config.MINIO_BUCKET not in buckets:
        s3.create_bucket(Bucket=config.MINIO_BUCKET)
    check(f"MinIO bucket '{config.MINIO_BUCKET}'", True)
except Exception as e:
    check("MinIO bucket", False, str(e))

# Local directories
for folder in ["tmp", "charts"]:
    os.makedirs(folder, exist_ok=True)
print(f"  {OK} Local directories ready")

print("\n" + "=" * 55)
if all_passed:
    print("  All checks passed. Ready to run the pipeline.")
    print()
    print("  python 01_data_ingestion.py")
    print("  python 02_spark_processing.py")
    print("  python 03_visualisation.py")
else:
    print("  Fix the issues above and re-run this script.")
print("=" * 55)
