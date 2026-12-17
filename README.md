# Uber NYC TLC — Data Engineering at Scale

A portfolio data engineering project: ingest New York City's high-volume
for-hire-vehicle trip records (every Uber, Lyft, and Via trip in NYC),
model them in dbt on Snowflake, and serve clean, tested marts.

## Data

- **Source:** NYC Taxi & Limousine Commission (TLC) trip records,
  High Volume For-Hire Vehicle (HVFHV) files — monthly Parquet.
  - Direct download: `https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_YYYY-MM.parquet`
  - S3 mirror (AWS Open Data): `s3://nyc-tlc/trip data/`
  - Verified Dec 2026: files exist for 2026-07, 2026-08, 2026-09.
  - Published monthly with ~2 months lag; 2025+ files add `cbd_congestion_fee`.
- **Dimension:** `data/reference/taxi_zone_lookup.csv` (265 zones).
- **Scope:** 2–3 months to start (e.g. 2026-07 to 2026-09). One month is
  ~20M trips. 
  Each row: pickup/dropoff times, taxi-zone IDs, trip miles, fare, tip, 
  payment type, company (via `hvfhs_license_num`: HV0003 = Uber, HV0005 = Lyft, HV0004 = Via,
  HV0002 = Juno).

## Architecture

```
TLC Parquet (S3 / CloudFront)
        │  Airflow monthly DAG: COPY INTO raw
        ▼
Snowflake RAW.hvfhv_trips            (bronze, as-loaded + load metadata)
        │  dbt
        ▼
STAGING  stg_hvfhv_trips             (typed, deduped, tested)
         stg_taxi_zones
        │
        ▼
MARTS    fct_trips                   (incremental, merge on trip_key)
         dim_zones, dim_companies
         mart_daily_zone_trips
         mart_hourly_demand
        │
        ▼
MetricFlow layer (~6 metrics: total trips, total revenue,
avg fare per mile, tip rate, ...) — phase 3, feeds the
semantic-model Q&A idea
```

Phase 2 adds a Kafka streaming spine: `kafka/producer.py` replays trip
records as events; a consumer micro-batches them into bronze.

## Setup

1. **Snowflake** — a trial account is enough. Run `snowflake/setup.sql`
   (creates warehouse `UBER_WH` (XS, auto-suspend 60s), database
   `UBER_NYC`, schemas `RAW` / `STAGING` / `MARTS`, Parquet file format,
   external stage on the public `s3://nyc-tlc` bucket).
2. **dbt** — `pip install -r requirements.txt`, copy
   `profiles.yml.example` to `~/.dbt/profiles.yml` and fill in your
   Snowflake account/user.
3. **Load month 1** — run the Airflow DAG (`airflow/dags/uber_monthly_batch.py`)
   or, for a first manual load:
   ```sql
   COPY INTO raw.hvfhv_trips
   FROM @raw.tlc_stage/trip-data/fhvhv_tripdata_2026-09.parquet
   FILE_FORMAT = (FORMAT_NAME = raw.parquet_format)
   MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
   ```
   Then `dbt run` and `dbt test`.
4. **GitHub** — `git init`, push to a new repo (suggested name:
   `uber-nyc-tlc-pipeline`).

## Decisions

- **Dedupe without a PK.** HVFHV rows have no trip ID. Staging dedupes on
  `(hvfhs_license_num, pickup_datetime, dropoff_datetime, PULocationID,
  DOLocationID, trip_miles)` and keeps one row.
- **Incremental by merge.** `fct_trips` is incremental on `trip_key`
  (MD5 of the dedupe keys) with `merge` strategy, so restated TLC files
  update rather than duplicate.
- **Zones are SCD1.** Taxi zones barely change; no snapshot overhead.
- **No Snowpipe auto-ingest.** The bucket is public and not ours, so no
  SQS notifications — the Airflow DAG triggers the COPY on a schedule.
- **Scope discipline.** 2–3 months only. The full archive is 800M+ rows;
  the point is the pipeline, not the storage bill.

## Project layout

```
dbt_project.yml  profiles.yml.example  requirements.txt
models/
  sources.yml
  staging/   stg_hvfhv_trips.sql  stg_taxi_zones.sql  schema.yml
  marts/     fct_trips.sql  dim_zones.sql  dim_companies.sql
             mart_daily_zone_trips.sql  mart_hourly_demand.sql  schema.yml
snowflake/setup.sql
airflow/dags/uber_monthly_batch.py
kafka/producer.py            (phase 2)
data/reference/taxi_zone_lookup.csv
```

## Status

- [x] Data source verified, zone lookup downloaded
- [x] dbt project scaffolded (staging + marts + tests)
- [x] Snowflake setup SQL + Airflow DAG skeleton
- [x] Snowflake account connected, first month loaded
- [ ] Phase 2: Kafka streaming spine
- [ ] Phase 3: MetricFlow metrics layer
