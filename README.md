# Payments analytics pipeline

Simplified copy of a PSP analytics stack: card payment events (authorization, capture, refund, chargeback) are generated, cleaned with Spark, loaded into BigQuery and modeled with dbt.

```
generator -> Kafka -> PySpark -> Parquet -> BigQuery (raw) -> dbt -> dashboard
```

## Status
- [x] Stage 1: event generator, Kafka producer/consumer, historical generator (11.7M events)
- [x] Stage 2: Spark cleaning job, BigQuery batch load
- [x] Stage 2b: Kafka -> Spark Structured Streaming (availableNow) -> Parquet -> BigQuery (`raw.payment_events_stream`)
- [x] Stage 3: dbt (staging view, dims as seeds, incremental fact, 3 marts, 16 tests on staging and fact; mart tests and the anomaly alert are in "To improve")
- [ ] Stage 4: Airflow
- [ ] Stage 5: CI, dashboard

## Stack
Python 3.12 (venv, dependencies in `requirements.txt`), Kafka (KRaft, Docker Compose), PySpark 3.5.3 with the Kafka connector `spark-sql-kafka-0-10_2.12:3.5.3` (its version must match PySpark), Parquet, BigQuery, dbt Core 1.12.8 (dbt-bigquery 1.12.5).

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


dbt (from the project root, venv active):
10. Set `GOOGLE_APPLICATION_CREDENTIALS` and `DBT_ENGINE_MANAGE_STATE=0` in the shell (see Design decisions). `profiles.yml` lives in `~/.dbt/`, not in the repo: BigQuery, `service-account`, `keyfile` read from the $env var, project `myproject1-233717`, dataset `analytics`, location `US`.
11. `dbt seed --project-dir dbt_project` loads the reference tables (provider, country, MCC).
12. `dbt run --project-dir dbt_project` builds staging, `fact_transactions` and three marts.
13. `dbt test --project-dir dbt_project` runs 16 data tests.
14. `dbt docs generate --project-dir dbt_project`, then `dbt docs serve --port 8081 --project-dir dbt_project` for the lineage graph.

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

- **dbt pinned to a stable release:** the first `pip install dbt-bigquery` pulled a beta of dbt Core (1.13.0-b1); pinned `dbt-core==1.12.8` and `dbt-bigquery==1.12.5`. dbt v2 exists, but the plan is built on Python tooling (Airflow, CI), so v1 stays for now.
- **dbt State disabled:** the `dbt-state` plugin (pulled in as a dependency) opens a browser login on the first run and hangs the terminal. It is turned off with `DBT_ENGINE_MANAGE_STATE=0`. Airflow and CI have no browser, so the variable must be set there too. dbt prints a deprecation warning about the `DBT_ENGINE` prefix; harmless for now.
- **Staging is a view:** `stg_payment_events` is a `UNION ALL` of history and stream with an explicit column list and a `record_source` column. `latency_ms` is cast to INT64 because the stream table has FLOAT64 (no fractional values, checked). History and stream share no `event_id` (checked with `UNION DISTINCT`: 11,505,205 + 12,442 = 11,517,647), so plain `UNION ALL` is safe.
- **Reference data as seeds:** `dim_provider`, `dim_country`, `dim_mcc` are CSV files loaded by `dbt seed`, with explicit string column types (`mcc` must be a string to join with events). Tests use `relationships` to the seeds instead of hardcoded value lists. MCC names are informal labels, not checked against an official list.
- **One row per transaction:** every transaction has exactly one authorization (checked: 6,006,500 of 6,006,500). `fact_transactions` collapses events into flags and timestamps for authorization, capture, refund and chargeback.
- **Incremental fact with `MERGE` and a 45-day lookback:** refund and chargeback arrive up to 40 days after authorization (generator setting), so each run recomputes the last 45 days (40 + 5 spare) relative to the latest date in the table. Idempotency verified: a second run left row count, approved count, chargeback count and total amount unchanged.
- **Marts are plain tables:** small and read by the dashboard. Approval rate and chargeback ratio store numerator and denominator, so higher-level rates are sums divided by sums, not averages of daily ratios. A chargeback is attributed to the authorization date. Latency percentiles are by day, provider and country only (adding MCC would make p99 noisy) and use `APPROX_QUANTILES`.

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
| Transactions in `fact_transactions` | 6,006,500 (one authorization each) |
| Approved / captured | 5,301,168 (88.3%) / 5,301,168 |
| Refunds / chargebacks | 158,492 (2.99% of captures) / 51,487 (0.97% of captures) |

Approval rate by provider (matches generator settings): payfast 0.78, paypal 0.90, adyen 0.92, stripe 0.93.

Chargeback ratio by country: BR 0.0293, UA 0.0058, GB 0.0048, US 0.0048, DE 0.0039.

Authorization latency (all transactions, `APPROX_QUANTILES`): p50 200 ms, p95 455 ms, p99 639 ms.

![dbt lineage graph](docs/dbt_lineage.png)

## To improve
- Move reference data (providers, countries, MCC) to a shared config or database instead of duplicating it in `events.py` and `history.py`.
- Streaming output grows by small files on every run (49 files after two runs). Needs compaction or a different trigger.
- Kafka has no volume: after `docker compose down` the topic is gone and the old checkpoint points to offsets that do not exist. Add a volume or clear the checkpoint together with the output.
- Late data and watermark are not implemented. The generator dates refund and chargeback in the future (event time = now + days), which would also break a watermark. Dedup state grows without limit.
- The streaming job does not save rejected rows (history writes them to `data/rejected`).
- History and stream date ranges overlap, but they share no `event_id`, so staging unions them with `UNION ALL`. The overlap is a test-data artifact.
- Spark prints `Failed to delete` for its temp dir on Windows after the job has finished. Harmless for the results, should go away when Spark runs in a container.
- Mart tests and the anomaly alert ("approval rate must not drop below a threshold" as a singular test) are not implemented yet.
- The stream job declares `latency_ms` as double while history has an integer; staging casts it. Fix the schema in `stream_clean.py`.
- Set `GOOGLE_APPLICATION_CREDENTIALS` and `DBT_ENGINE_MANAGE_STATE` permanently, and replace the `DBT_ENGINE` variable once there is a way to turn dbt State off.
- Staging is a view, so every query on it reads raw tables in full; materialize it as a table if marts get slow or expensive. Marts are rebuilt fully on each run.
- Mart row counts and the 45-day lookback were verified on generated data only.