"""
02_spark_processing.py
Distributed data processing using Apache PySpark 3.5.1.

Reads all three datasets from MinIO via the S3A connector,
performs distributed cleaning, joining, and aggregation,
then writes results directly from Spark to MongoDB Atlas.

Usage (set environment variables first — see README):
    python 02_spark_processing.py
"""

import os
import sys
import config

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType
from pyspark.sql.window import Window
from pymongo import MongoClient

if not os.environ.get("JAVA_HOME"):
    print("WARNING: JAVA_HOME is not set. See README for setup instructions.")

JARS = ",".join([
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "com.amazonaws:aws-java-sdk-bundle:1.12.262",
    "org.mongodb.spark:mongo-spark-connector_2.12:10.3.0",
])

print("=" * 60)
print("  Urban Pulse — Step 2: PySpark Processing")
print("=" * 60)

spark = (
    SparkSession.builder
    .appName("UrbanPulse_NYC")
    .config("spark.jars.packages",                               JARS)
    .config(f"spark.hadoop.fs.s3a.endpoint",                     config.MINIO_ENDPOINT)
    .config("spark.hadoop.fs.s3a.access.key",                    config.MINIO_ACCESS_KEY)
    .config("spark.hadoop.fs.s3a.secret.key",                    config.MINIO_SECRET_KEY)
    .config("spark.hadoop.fs.s3a.path.style.access",             "true")
    .config("spark.hadoop.fs.s3a.impl",                          "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled",        "false")
    .config("spark.mongodb.write.connection.uri",                 config.MONGO_URI)
    .config("spark.mongodb.write.database",                       config.MONGO_DB)
    .config("spark.driver.memory",                                "4g")
    .config("spark.executor.memory",                              "4g")
    .config("spark.sql.shuffle.partitions",                       "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
print(f"  PySpark {spark.version} session started.\n")


def s3(key):
    return f"s3a://{config.MINIO_BUCKET}/{key}"


def save(df, collection):
    n = df.count()
    print(f"  Writing {n:,} rows → {collection}")
    (
        df.write.format("mongodb")
        .mode("overwrite")
        .option("database",   config.MONGO_DB)
        .option("collection", collection)
        .save()
    )


# ── Load Dataset 1: Taxi ──────────────────────────────────────
print("[1/4] Loading taxi data from MinIO...")

taxi = (
    spark.read.parquet(
        s3("raw/tlc/yellow_tripdata_2024-01.parquet"),
        s3("raw/tlc/yellow_tripdata_2024-02.parquet"),
        s3("raw/tlc/yellow_tripdata_2024-03.parquet"),
    )
    .filter(F.col("tpep_pickup_datetime").isNotNull())
    .filter(F.col("fare_amount").between(0.01, 499.99))
    .filter(F.col("trip_distance").between(0.01, 99.99))
    .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
    .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
    .withColumn("day_of_week", F.dayofweek("tpep_pickup_datetime"))
    .withColumn("is_weekend",
        F.when(F.col("day_of_week").isin([1, 7]), 1).otherwise(0))
    .withColumn("borough",
        F.when(F.col("PULocationID").between(4,   90),  "Manhattan")
         .when(F.col("PULocationID").between(91,  130), "Brooklyn")
         .when(F.col("PULocationID").between(131, 200), "Queens")
         .when(F.col("PULocationID").between(201, 230), "Bronx")
         .when(F.col("PULocationID").between(1,   3),   "EWR")
         .otherwise("Staten Island"))
    .select("pickup_date", "pickup_hour", "day_of_week", "is_weekend",
            "borough", "fare_amount", "trip_distance",
            "passenger_count", "PULocationID", "DOLocationID")
    .cache()
)
print(f"  Taxi records after cleaning: {taxi.count():,}\n")


# ── Load Dataset 2: 311 Complaints ───────────────────────────
print("[2/4] Loading 311 data from MinIO...")

complaints = (
    spark.read.option("multiLine", True)
    .json(s3("raw/311/nyc_311_jan_mar_2024.json"))
    .withColumn("complaint_ts",
        F.to_timestamp("created_date", "yyyy-MM-dd'T'HH:mm:ss.SSS"))
    .filter(F.col("complaint_ts").isNotNull())
    .filter(F.col("borough").isNotNull())
    .withColumn("borough",
        F.when(F.upper(F.trim(F.col("borough"))) == "MANHATTAN",     "Manhattan")
         .when(F.upper(F.trim(F.col("borough"))) == "BROOKLYN",      "Brooklyn")
         .when(F.upper(F.trim(F.col("borough"))) == "QUEENS",        "Queens")
         .when(F.upper(F.trim(F.col("borough"))) == "BRONX",         "Bronx")
         .when(F.upper(F.trim(F.col("borough"))) == "STATEN ISLAND", "Staten Island")
         .otherwise("Unknown"))
    .withColumn("complaint_date", F.to_date("complaint_ts"))
    .withColumn("complaint_hour", F.hour("complaint_ts"))
    .cache()
)
print(f"  311 records after cleaning: {complaints.count():,}\n")


# ── Load Dataset 3: Weather ───────────────────────────────────
print("[3/4] Loading weather data from MinIO...")

weather = (
    spark.read.option("multiLine", True)
    .json(s3("raw/weather/nyc_weather_hourly_jan_mar_2024.json"))
    .withColumn("weather_ts",   F.to_timestamp("datetime", "yyyy-MM-dd'T'HH:mm"))
    .withColumn("weather_date", F.to_date("weather_ts"))
    .withColumn("weather_hour", F.hour("weather_ts"))
    .withColumn("temperature_c",    F.col("temperature_c").cast(DoubleType()))
    .withColumn("precipitation_mm", F.col("precipitation_mm").cast(DoubleType()))
    .withColumn("windspeed_kmh",    F.col("windspeed_kmh").cast(DoubleType()))
    .withColumn("weathercode",      F.col("weathercode").cast(IntegerType()))
    .withColumn("weather_severity",
        F.when(F.col("weathercode").between(0,  2),  "Clear")
         .when(F.col("weathercode").between(3,  49), "Cloudy")
         .when(F.col("weathercode").between(50, 69), "Rain")
         .when(F.col("weathercode").between(70, 79), "Snow")
         .otherwise("Severe"))
    .cache()
)
print(f"  Weather records: {weather.count():,}\n")


# ── Analysis ──────────────────────────────────────────────────
print("[4/4] Running analyses and writing to MongoDB...\n")

# RQ1: Borough demand — weekday vs weekend
q1 = (
    taxi.groupBy("borough", "is_weekend", "pickup_date")
    .agg(
        F.count("*").alias("trip_count"),
        F.round(F.sum("fare_amount"), 2).alias("total_revenue"),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
        F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
    )
    .withColumn("day_type",
        F.when(F.col("is_weekend") == 1, "Weekend").otherwise("Weekday"))
    .orderBy("pickup_date", "borough")
)
save(q1, config.MONGO_COLLECTIONS["q1"])

# RQ2: 311 complaint surge vs taxi trips
daily_complaints = (
    complaints.groupBy("complaint_date", "borough")
    .agg(F.count("*").alias("complaint_count"))
)

w7 = Window.partitionBy("borough").orderBy("complaint_date").rowsBetween(-6, 0)

complaints_surged = (
    daily_complaints
    .withColumn("rolling_avg", F.round(F.avg("complaint_count").over(w7), 2))
    .withColumn("surge_flag",
        F.when(F.col("complaint_count") > F.col("rolling_avg") * 1.5, 1).otherwise(0))
)

daily_taxi = (
    taxi.groupBy("pickup_date", "borough")
    .agg(F.count("*").alias("trip_count"), F.round(F.avg("fare_amount"), 2).alias("avg_fare"))
    .withColumnRenamed("pickup_date", "trip_date")
)

q2 = (
    complaints_surged
    .join(daily_taxi,
          (complaints_surged["complaint_date"] == daily_taxi["trip_date"]) &
          (complaints_surged["borough"]         == daily_taxi["borough"]),
          how="inner")
    .select(
        complaints_surged["complaint_date"].alias("date"),
        complaints_surged["borough"],
        "complaint_count", "rolling_avg", "surge_flag", "trip_count", "avg_fare")
    .orderBy("date", "borough")
)
save(q2, config.MONGO_COLLECTIONS["q2"])

# RQ3: Weather + complaint density → fare surge
hourly_complaints = (
    complaints.groupBy("complaint_date", "complaint_hour", "borough")
    .agg(F.count("*").alias("hourly_complaints"))
)

w24 = Window.partitionBy("borough").orderBy("pickup_date", "pickup_hour").rowsBetween(-23, 0)

hourly_taxi = (
    taxi.groupBy("pickup_date", "pickup_hour", "borough")
    .agg(F.count("*").alias("trip_count"), F.round(F.avg("fare_amount"), 2).alias("avg_fare"))
    .withColumn("baseline", F.round(F.avg("avg_fare").over(w24), 2))
    .withColumn("surge_flag",
        F.when(F.col("avg_fare") > F.col("baseline") * 1.2, 1).otherwise(0))
)

q3 = (
    hourly_taxi
    .join(weather,
          (hourly_taxi["pickup_date"] == weather["weather_date"]) &
          (hourly_taxi["pickup_hour"] == weather["weather_hour"]),
          how="inner")
    .join(hourly_complaints,
          (hourly_taxi["pickup_date"]  == hourly_complaints["complaint_date"]) &
          (hourly_taxi["pickup_hour"]  == hourly_complaints["complaint_hour"]) &
          (hourly_taxi["borough"]      == hourly_complaints["borough"]),
          how="left")
    .select(
        hourly_taxi["pickup_date"].alias("date"),
        hourly_taxi["pickup_hour"].alias("hour"),
        hourly_taxi["borough"],
        "trip_count", "avg_fare", "baseline", "surge_flag",
        "temperature_c", "precipitation_mm", "windspeed_kmh", "weather_severity",
        F.coalesce(hourly_complaints["hourly_complaints"], F.lit(0)).alias("hourly_complaints"))
    .orderBy("date", "hour", "borough")
)
save(q3, config.MONGO_COLLECTIONS["q3"])

# Pipeline summary via pymongo
client = MongoClient(config.MONGO_URI)
db     = client[config.MONGO_DB]
db["pipeline_summary"].drop()
db["pipeline_summary"].insert_many([
    {"metric": "blob_storage",   "value": "MinIO (S3-compatible)"},
    {"metric": "processing",     "value": "Apache PySpark 3.5.1"},
    {"metric": "output_db",      "value": "MongoDB Atlas"},
    {"metric": "start_date",     "value": config.START_DATE},
    {"metric": "end_date",       "value": config.END_DATE},
])
client.close()

spark.stop()

print("\n" + "=" * 60)
print("  Processing complete.")
print(f"  MongoDB: {config.MONGO_DB}")
for k, v in config.MONGO_COLLECTIONS.items():
    print(f"    {v}")
print("  Run: python 03_visualisation.py")
print("=" * 60)
