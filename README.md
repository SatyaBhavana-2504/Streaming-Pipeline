# Real-Time Event Streaming Pipeline

A streaming data engineering project that processes IoT sensor events using PySpark Structured Streaming in Microsoft Fabric, with windowed aggregations and alert detection written to Delta Lake tables.

## What This Project Does

Simulates 20 IoT devices sending temperature and humidity readings every few seconds. The pipeline:

1. Ingests events as they arrive using `readStream`
2. Applies 5-minute tumbling window aggregations per device
3. Flags abnormal events (high temperature or critical status) as alerts
4. Writes results to Delta Lake tables for SQL monitoring

## Dataset

`sensor_events.csv` — 10,000 synthetic IoT sensor records from 20 devices, with a mix of normal, warning, and critical events. Each row represents one sensor reading with a timestamp.

| Column | Description |
|--------|-------------|
| event_id | Unique event identifier |
| device_id | Device code (DEVICE_001 to DEVICE_020) |
| temperature | Celsius reading (18–45°C) |
| humidity | Percentage (30–90%) |
| event_timestamp | Timestamp of reading |
| event_type | normal / warning / critical |

## Tech Stack

- **Microsoft Fabric** — Lakehouse + Notebooks
- **PySpark Structured Streaming** — Stream processing
- **Delta Lake** — Output sink with ACID guarantees
- **SQL Analytics Endpoint** — Monitoring and querying results

## Project Structure

```
streaming-pipeline/
├── data/
│   └── sensor_events.csv
├── notebooks/
│   └── streaming_pipeline.ipynb
└── sql/
    └── monitoring_queries.sql
```

## How to Run

1. Create a Fabric Lakehouse
2. Upload `sensor_events.csv` to `Files/streaming/sensor_events/`
3. Open and run `streaming_pipeline.ipynb`
4. Query output tables using SQL monitoring queries

## Key Concepts Used

| Concept | Where Used |
|---------|-----------|
| `readStream` | Continuous file-based ingestion |
| Schema definition | Avoids inference errors in streaming |
| Watermark (10 min) | Handles late-arriving events |
| Tumbling window (5 min) | Aggregate readings per device per window |
| `outputMode('append')` | Each batch appends new rows to Delta table |
| Checkpoint location | Tracks stream progress for fault tolerance |

## Issues I Ran Into

During development, I hit two schema mismatch errors:
- The `event_timestamp` column was read as a string and needed explicit casting to `TimestampType` before windowing
- The initial schema inference was wrong for `temperature` (was reading as string), fixed by defining schema explicitly

Defining the schema upfront (instead of using `inferSchema`) resolved both issues.

## What I Learned

- Streaming requires explicit schema — `inferSchema` doesn't work reliably with `readStream`
- Watermarking is necessary to handle out-of-order events in windowed aggregations
- Checkpointing is important for stream recovery — without it the stream restarts from scratch
- Delta Lake's `append` output mode works well for streaming results
