# Payments analytics pipeline

Simplified copy of a PSP analytics stack: card payment events (authorization, capture, refund, chargeback) are generated, cleaned with Spark, loaded into BigQuery and modeled with dbt.

```
generator -> Kafka -> PySpark -> Parquet -> BigQuery (raw) -> dbt -> dashboard
```

## Status
- [x] Stage 1: event generator, Kafka producer/consumer, historical generator (11.7M events)
- [x] Stage 2: Spark cleaning job, BigQuery batch load
- [x] Stage 2b: Kafka -> Spark Structured Streaming (availableNow) -> Parquet -> BigQuery (`raw.payment_events_stream`)
- [ ] Stage 3: dbt (staging, fact/dim, marts, tests)
- [ ] Stage 4: Airflow
- [ ] Stage 5: CI, dashboard

## Stack
Python 3.12 (venv, dependencies in `requirements.txt`), Kafka (KRaft, Docker Compose), PySpark 3.5.3 with the Kafka connector `spark-sql-kafka-0-10_2.12:3.5.3` (its version must match PySpark), Parquet, BigQuery, dbt.

## How to run
1. `docker compose up -d` (Kafka + Kafka UI at localhost:8080), create topic `payment_events` with 3 partitions.
2. `python generator/history.py` writes ~11.7M events to `data/history` (about 3 minutes).
3. `python spark/clean_history.py` dedups, validates, partitions by date into `data/clean`.
4. `python spark/repack_for_bq.py` compacts into 12 files in `data/bq_load`.
5. `python load/load_to_bq.py --folder data/bq_load --table raw.payment_events` loads into BigQuery (needs `GOOGLE_APPLICATION_CREDENTIALS`).


Streaming path (Kafka must be running and the topic created):
6. `python generator/producer.py 1500` sends 1500 transactions (about 2 events each) to the topic.
7. `python spark/stream_clean.py` reads new messages from the checkpoint offset, validates, dedups by `event_id`, writes Parquet to `data/stream_clean`.
8. `python spark/repack_stream_for_bq.py` merges everything into one file in `data/stream_bq_load`.
9. `python load/load_to_bq.py --folder data/stream_bq_load --table raw.payment_events_stream` replaces the stream table.

## Design decisions
- **Realistic dirt in data:** one provider (`payfast`) has a lower approval rate, `BR` has more chargebacks, 2% duplicate events and 2% missing `mcc`/`card_bin`.
- **Kafka key = transaction_id:** all events of one transaction land in one partition and stay ordered.
- **History bypasses Kafka:** pushing 10M+ rows through a local single-broker Kafka is slow and adds no value for a one-time backfill. Streaming path demonstrates ordering and dedup.
- **Generated in chunks with numpy:** 500k transactions per chunk keeps memory low; 11.7M events in ~3 minutes.
- **Quarantine for bad rows:** invalid rows go to `data/rejected` instead of being dropped silently.
- **Idempotent jobs:** `overwrite` mode and `WRITE_TRUNCATE` make reruns safe.
- **Small files problem:** date-partitioned Spark output created thousands of small files, and one BigQuery load job per file was too slow. Fixed by `repartition("event_date")` and a compaction step to 12 large files before loading.
- **Batch load to BigQuery:** free and needs no streaming.

- **Spark keeps its own offsets:** the streaming job does not use a Kafka consumer group. Its position is stored in the checkpoint (`data/checkpoints/stream_clean`), so it is not visible in Kafka UI; lag is computed by hand (end offset in Kafka minus offset in the checkpoint). A second run reads only new messages.
- **Shared cleaning rules:** validation and `event_date` logic live in `spark/cleaning.py` and are used by both the history and the streaming job.
- **Everything in UTC:** the first history run computed `event_date` in the laptop time zone, and 1,259,341 of 11,505,205 rows (10.9%) landed in the wrong date. Found by comparing `event_date` with `DATE(event_time)` in BigQuery. Fixed with `spark.sql.session.timeZone = UTC`, reloaded, mismatches now 0.
- **Stream table is replaced on every load:** one compacted file and `WRITE_TRUNCATE`, so the table is an exact copy of the Parquet output. Fine for small volume.
- **Dedup across runs verified:** `COUNT(*)` equals `COUNT(DISTINCT event_id)` in the stream table after two runs.

## Results
| Step | Rows |
|---|---|
| History: raw events | 11,734,814 |
| History: duplicates removed | 229,609 (1.96%) |
| History: clean events in BigQuery | 11,505,205 |
| History: rows with wrong `event_date` before UTC fix | 1,259,341 (10.9%), now 0 |
| Stream run 1: sent / clean | 9,775 / 9,583 |
| Stream run 2: sent / added | 2,912 / 2,859 |
| Stream table in BigQuery | 12,442 (all `event_id` unique) |

## To improve
- Move reference data (providers, countries, MCC) to a shared config or database instead of duplicating it in `events.py` and `history.py`.
- Streaming output grows by small files on every run (49 files after two runs). Needs compaction or a different trigger.
- Kafka has no volume: after `docker compose down` the topic is gone and the old checkpoint points to offsets that do not exist. Add a volume or clear the checkpoint together with the output.
- Late data and watermark are not implemented. The generator dates refund and chargeback in the future (event time = now + days), which would also break a watermark. Dedup state grows without limit.
- The streaming job does not save rejected rows (history writes them to `data/rejected`).
- History and stream date ranges overlap. Decide how to union them in dbt staging.
- Spark prints `Failed to delete` for its temp dir on Windows after the job has finished. Harmless for the results, should go away when Spark runs in a container.