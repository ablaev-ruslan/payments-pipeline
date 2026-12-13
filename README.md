# Payments analytics pipeline

Simplified copy of a PSP analytics stack: card payment events (authorization, capture, refund, chargeback) are generated, cleaned with Spark, loaded into BigQuery and modeled with dbt.

```
generator -> Kafka -> PySpark -> Parquet -> BigQuery (raw) -> dbt -> dashboard
```

## Status
- [x] Stage 1: event generator, Kafka producer/consumer, historical generator (11.7M events)
- [x] Stage 2: Spark cleaning job, BigQuery batch load
- [ ] Stage 2b: Kafka -> Spark Structured Streaming (availableNow)
- [ ] Stage 3: dbt (staging, fact/dim, marts, tests)
- [ ] Stage 4: Airflow
- [ ] Stage 5: CI, dashboard

## Stack
Python 3.12, Kafka (KRaft, Docker Compose), PySpark 3.5.3, Parquet, BigQuery, dbt.

## How to run
1. `docker compose up -d` (Kafka + Kafka UI at localhost:8080), create topic `payment_events` with 3 partitions.
2. `python generator/history.py` writes ~11.7M events to `data/history` (about 3 minutes).
3. `python spark/clean_history.py` dedups, validates, partitions by date into `data/clean`.
4. `python spark/repack_for_bq.py` compacts into 12 files in `data/bq_load`.
5. `python load/load_to_bq.py` loads into `raw.payment_events` (needs `GOOGLE_APPLICATION_CREDENTIALS`).

## Design decisions
- **Realistic dirt in data:** one provider (`payfast`) has a lower approval rate, `BR` has more chargebacks, 2% duplicate events and 2% missing `mcc`/`card_bin`.
- **Kafka key = transaction_id:** all events of one transaction land in one partition and stay ordered.
- **History bypasses Kafka:** pushing 10M+ rows through a local single-broker Kafka is slow and adds no value for a one-time backfill. Streaming path demonstrates ordering and dedup.
- **Generated in chunks with numpy:** 500k transactions per chunk keeps memory low; 11.7M events in ~3 minutes.
- **Quarantine for bad rows:** invalid rows go to `data/rejected` instead of being dropped silently.
- **Idempotent jobs:** `overwrite` mode and `WRITE_TRUNCATE` make reruns safe.
- **Small files problem:** date-partitioned Spark output created thousands of small files, and one BigQuery load job per file was too slow. Fixed by `repartition("event_date")` and a compaction step to 12 large files before loading.
- **Batch load to BigQuery:** free and needs no streaming.

## Results
| Step | Rows |
|---|---|
| Raw events | 11,734,814 |
| Duplicates removed | 229,609 (1.96%) |
| Clean events in BigQuery | 11,505,205 |

## To improve
- Move reference data (providers, countries, MCC) to a shared config or database instead of duplicating it in `events.py` and `history.py`.