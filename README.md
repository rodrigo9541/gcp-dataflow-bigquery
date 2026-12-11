# GCP Dataflow -> BigQuery (Apache Beam)

![CI](https://github.com/rodrigo9541/gcp-dataflow-bigquery/actions/workflows/ci.yml/badge.svg)
![GCP](https://img.shields.io/badge/GCP-Dataflow-4285F4?logo=googlecloud&logoColor=white)
![Apache Beam](https://img.shields.io/badge/Apache%20Beam-2.x-FF6D00?logo=apache&logoColor=white)
![Pub/Sub](https://img.shields.io/badge/Pub%2FSub-streaming-4285F4?logo=googlepubsub&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-partitioned-669DF6?logo=googlebigquery&logoColor=white)

A streaming **Apache Beam** pipeline that reads purchase events from **Pub/Sub**, computes per-minute revenue by country, and writes to a partitioned **BigQuery** table - running on **Dataflow** in production and the **DirectRunner** locally. The transforms are tested with Beam's `TestPipeline`, so the exact code that runs on Dataflow is the code under test.

## Architecture

```mermaid
flowchart LR
    app[Services] -->|publish| ps[(Pub/Sub<br/>purchases)]
    ps --> beam[Beam on Dataflow<br/>parse + 1-min windows]
    beam -->|streaming insert| bq[(BigQuery<br/>revenue_per_minute)]
    bq --> view[daily_revenue view]
    view --> bi[Looker Studio / BI]
```

## Why this design

- **Same code, two runners.** `transforms.py` has the parsing and aggregation; `pipeline.py` just wires Pub/Sub and BigQuery around it. Tests run the transforms on the **DirectRunner** with no GCP, so CI is cheap and fast.
- **Bad data can't stall the stream.** `ParsePurchase` drops malformed JSON, non-purchases, bad currencies and negative amounts (a real deployment routes these to a dead-letter topic via a tagged output).
- **Late-data aware.** 1-minute fixed windows with 10 minutes of allowed lateness, so stragglers still land in the right window.
- **Cheap BigQuery.** The target table is **partitioned by date and clustered by country**, so the daily view scans next to nothing.

## What's here

| Part | File | Notes |
|---|---|---|
| Transforms | `src/pipeline/transforms.py` | `ParsePurchase` DoFn + `RevenueByCountry` PTransform (tested) |
| Pipeline | `src/pipeline/pipeline.py` | Pub/Sub -> window -> revenue -> BigQuery; `--direct` for local runs |
| BigQuery | `bigquery/schema.json`, `bigquery/daily_revenue.sql` | Table schema + daily rollup view |
| Tests | `tests/test_transforms.py` | `TestPipeline` + `assert_that`: filtering and per-country sums |

## Run it

```bash
pip install -e ".[dev]"
PYTHONPATH=src pytest -q                         # DirectRunner, no GCP

# local end-to-end on a file
python -m pipeline.pipeline --direct events.jsonl

# on Dataflow
python -m pipeline.pipeline \
    --runner DataflowRunner --project my-proj --region us-central1 \
    --subscription projects/my-proj/subscriptions/purchases \
    --table my-proj:analytics.revenue_per_minute \
    --temp_location gs://my-bucket/tmp
```
