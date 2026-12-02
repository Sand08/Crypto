# Real-Time Crypto Market Data Pipeline on GCP

**Batch and streaming ingestion of crypto market data into BigQuery, with PySpark on Dataproc and dbt models that combine historical candles with real-time trades.**

The pipeline tracks five USD pairs (BTC, ETH, BNB, SOL, ADA). It collects real-time ticker data from Coinbase, backfills one year of hourly OHLC candles from Binance, lands everything in BigQuery, and models it with dbt into an analysis-ready table.

## Architecture

```mermaid
flowchart LR
    subgraph Batch path
    A[Coinbase REST API] --> B[Cloud Function<br/>fetch_crypto_to_gcs]
    B --> C[(Cloud Storage<br/>crypto_realtime/incoming)]
    T[Cloud Function<br/>trigger_crypto_spark_job] --> D[Dataproc<br/>PySpark job gcs_to_bq.py]
    C --> D
    D --> E[(BigQuery<br/>crypto_raw.raw_realtime_crypto_trades)]
    D --> C2[(GCS processed/)]
    end
    subgraph Streaming path
    W[Coinbase WebSocket<br/>ticker channel] --> S[stream_realtime_crypto.py<br/>buffered inserts]
    S --> E
    end
    subgraph Historical
    BN[Binance klines API<br/>1h, 365 days] --> H[backfill_historic_ohlc.py]
    H --> F[(BigQuery<br/>crypto_raw.raw_historic_crypto_ohlc)]
    end
    E --> G[dbt staging models]
    F --> G
    G --> M[(crypto_marts.crypto_full_model)]
```

## How it works

| Component | File | What it does |
|---|---|---|
| Real-time fetch (batch) | `fetch_real_time_data/main.py` | HTTP Cloud Function that pulls the latest ticker data for the 5 pairs from Coinbase (rate-limited client in `coinbase_api.py`) and writes a JSON file to Cloud Storage |
| Spark trigger | `gcp-spark-trigger-fn/main.py` | HTTP Cloud Function that submits the PySpark job to a Dataproc cluster |
| GCS → BigQuery | `open_spark_job/gcs_to_bq.py` | PySpark job: reads new JSON files from `incoming/`, keeps only the columns in the BigQuery table, writes to BigQuery, then moves the files to `processed/` |
| Streaming ingest | `stream_realtime_crypto.py` | Subscribes to the Coinbase WebSocket ticker channel, buffers events and writes them to BigQuery in batches |
| Simple REST ingest | `realtime_ingest_rest.py` | Alternative polling script that writes ticker data straight to BigQuery |
| Historical backfill | `backfill_historic_ohlc.py` | One year of hourly candles per pair from Binance, paginated in 1,000-candle requests, loaded to BigQuery in batches of 5,000 rows |
| Short history | `load_historic_ohlc.py` | Last 7 days of hourly candles from Coinbase (quick start) |
| dbt | `models/` | Staging views clean and type the raw tables; `combined/crypto_full_model.sql` joins hourly OHLC candles with minute-level aggregated real-time data (average price, bid/ask, traded volume) as a table in `crypto_marts` |

## dbt models

```
models/
├── source.yml                       # crypto_raw.raw_realtime_crypto_trades, raw_historic_crypto_ohlc
├── staging/
│   ├── stg_crypto_realtime.sql      # safe casts, unix → TIMESTAMP (view, crypto_staging)
│   └── stg_crypto_ohlc.sql          # cleaned OHLC candles (view, crypto_staging)
└── combined/
    └── crypto_full_model.sql        # OHLC + real-time aggregates (table, crypto_marts)
```

## Tech stack

Python · Google Cloud Functions · Cloud Storage · Dataproc (PySpark) · BigQuery · dbt · Coinbase REST + WebSocket APIs · Binance API

## Running it

### Prerequisites
- A GCP project with BigQuery, Cloud Storage, Cloud Functions and Dataproc enabled
- `gcloud` CLI authenticated (`gcloud auth application-default login`)
- dbt with the BigQuery adapter (`pip install dbt-bigquery`)

The project ID, bucket names, region and cluster name are set as constants at the top of each script (`PROJECT_ID`, `BUCKET_NAME`, `CLUSTER_NAME`, …). Change them to your own resources before running.

### Steps

```bash
pip install -r requirements.txt

# 1. Load history (one year of hourly candles from Binance)
python backfill_historic_ohlc.py

# 2a. Stream real-time ticks directly into BigQuery
python stream_realtime_crypto.py

# 2b. Or deploy the batch path
gcloud functions deploy fetch_crypto_to_gcs --runtime python311 --trigger-http --source fetch_real_time_data
gcloud functions deploy trigger_crypto_spark_job --runtime python311 --trigger-http --source gcp-spark-trigger-fn
gsutil cp open_spark_job/gcs_to_bq.py gs://<your-scripts-bucket>/

# 3. Build the dbt models
dbt run
```

## Possible next steps

- Schedule the Cloud Functions with Cloud Scheduler, or orchestrate the whole flow with Airflow / Cloud Composer
- Move configuration into environment variables
- dbt tests (not null, unique keys) and a dashboard on top of `crypto_full_model`

## Author

**Sandeep Sharma**, data and AI engineer based in Freiburg, Germany. [LinkedIn](https://www.linkedin.com/in/sandeep-sharma-75b3aa14b) · [GitHub](https://github.com/Sand08)
