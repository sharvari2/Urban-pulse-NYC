# Urban Pulse — NYC Distributed Big Data Pipeline

Distributed data engineering pipeline analysing NYC taxi mobility, citizen complaints, and weather disruption using Apache PySpark, MinIO, and MongoDB Atlas.

## Results of Research Question 
* RQ1 — Borough demand (weekday vs weekend) — Queens recorded the highest taxi trip volume on both weekdays and weekends, while average fares were slightly higher during weekends across all boroughs.

* RQ2 — 311 complaint surges vs taxi trips — Manhattan exhibited a strong negative correlation (r = −0.546) between 311 complaint surges and taxi trip activity, with the strongest impact observed within 24 hours of surge onset.

* RQ3 — Weather + complaints → fare surges — Precipitation was identified as a significant positive predictor of fare surge rates, with snowfall resulting in the highest average taxi fares across boroughs.


## Pipeline Architecture

Data Sources
    NYC TLC Taxi (Parquet · 9.55M rows)
    NYC 311 Service Requests (Socrata API · JSON)
    Open-Meteo Weather API (REST · JSON)
           │
           ▼
    MinIO Blob Storage
    raw/tlc/  ·  raw/311/  ·  raw/weather/
           │
           ▼
    Apache PySpark 3.5.1
    GroupBy  ·  Window Functions  ·  Star Joins
           │
           ▼
    MongoDB Atlas
    q1_borough_demand  ·  q2_complaint_lag  ·  q3_fare_surge
           │
           ▼
    Follow-up Analysis
    Matplotlib  ·  Seaborn  ·  6 publication-quality charts


## Repository Structure

urban-pulse-nyc/
├── config.py                   # Credentials and settings
├── 00_setup_check.py           # Environment verification
├── 01_data_ingestion.py        # Download datasets → MinIO
├── 02_spark_processing.py      # PySpark analysis → MongoDB
├── 03_visualisation.py         # Charts from MongoDB results
├── charts/                     # Output figures (auto-generated)
│   ├── fig1_q1_trip_count.png
│   ├── fig2_q1_avg_fare.png
│   ├── fig3_q2_complaint_vs_trips.png
│   ├── fig4_q2_correlation.png
│   ├── fig5_q3_fare_by_weather.png
│   └── fig6_q3_surge_vs_rain.png
├── requirements.txt
├── LICENSE
└── README.md

## Tech Stack

`Python 3.12` · `Apache PySpark 3.5.1` · `MinIO` · `MongoDB Atlas` · `Matplotlib` · `Seaborn` · `Socrata SODA API` · `Open-Meteo API`

## Requirements

- Python 3.10+
- Java 11 ([Adoptium JDK 11](https://adoptium.net/temurin/releases/?version=11))
- MinIO ([download](https://dl.min.io/server/minio/release/windows-amd64/minio.exe))
- MongoDB Atlas free tier account

## Install

git clone https://github.com/<your-username>/urban-pulse-nyc.git
cd urban-pulse-nyc
pip install -r requirements.txt


## Configure

Edit the `config.py` file and fill in your credentials:


MINIO_ENDPOINT   = "http://127.0.0.1:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
MONGO_URI        = "mongodb+srv://<user>:<password>@<cluster>.mongodb.net/"


## Run

Start MinIO in a separate terminal:

C:\minio\minio.exe server C:\minio\data --console-address ":9001"


Run scripts in order:

python 00_setup_check.py        # verify environment
python 01_data_ingestion.py     # ingest data to MinIO
python 02_spark_processing.py   # Spark analysis to MongoDB
python 03_visualisation.py      # generate charts


## Datasets

* NYC TLC Yellow Taxi Trips — [https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page] — 9.55 million records
* NYC 311 Service Requests — [https://data.cityofnewyork.us/resource/erm2-nwe9.json] — 50,000 records
* Open-Meteo Historical Weather — [https://archive-api.open-meteo.com/v1/archive] — 2,184 hourly observations

