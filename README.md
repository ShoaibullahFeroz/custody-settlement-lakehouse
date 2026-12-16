# Custody Settlement Lakehouse

End-to-end data platform for a securities custodian: daily trades, positions,
cash balances, securities master and corporate actions land in S3, are
validated and deduplicated by PySpark, loaded into Snowflake, modelled with
dbt, and orchestrated by Airflow — with settlement-fail detection, position
reconciliation, cash forecasting and NAV as first-class outputs.

Built for the failure modes that actually happen in custody operations:
re-sent files, corrected trades (versioned), late-arriving trades after a
partition closed, splits/dividends, unsettled trades aging into fails, and
buy settlements that would overdraw an account.

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        BRK[Broker / custodian files]
        CA[Corporate actions feed]
        STL[Settlement confirmations]
    end
    subgraph S3["S3 zones"]
        L[landing/]
        RAW[raw/ parquet<br/>partitioned by business_date]
        CUR[curated/]
        Q[quarantine/]
    end
    subgraph Spark["PySpark"]
        ING[ingest: schema enforcement<br/>dedupe max version, quarantine]
        CURJ[curated: split adjustment<br/>settlement fails]
    end
    subgraph SF["Snowflake CUSTODY"]
        SRAW[RAW tables + COPY INTO]
        STREAM[Stream + Task MERGE<br/>trades_current]
        DBT[dbt staging / intermediate / marts<br/>snapshots SCD2, tests]
    end
    AF[Airflow daily DAG<br/>sensors, retries, SLA, backfill]
    OPS[Ops: fails aging, breaks,<br/>cash shortfall, NAV, concentration]

    BRK --> L; CA --> L; STL --> L
    L --> ING --> RAW
    ING -->|bad rows| Q
    RAW --> CURJ --> CUR
    RAW -->|delete + COPY per business_date| SRAW
    SRAW --> STREAM
    SRAW --> DBT --> OPS
    AF -.orchestrates.-> ING
    AF -.orchestrates.-> CURJ
    AF -.orchestrates.-> DBT
```

## Repository layout

| Path | What |
|---|---|
| `src/custody/` | Pure-Python domain logic: models, reconciliation, fails, cash forecast, NAV, concentration, quality gates, S3 IO, config. No cloud imports — fully unit-tested. |
| `spark_jobs/` | PySpark landing→raw→curated jobs with explicit schemas |
| `snowflake/` | Databases/roles, raw DDL + COPY pattern, streams/tasks MERGE, masking |
| `dbt/` | Sources with freshness, staging/intermediate/marts, singular tests, SCD2 snapshots, macros |
| `airflow/dags/` | Daily pipeline DAG with S3 sensors, retries, SLA, backfill-safe idempotency |
| `scripts/` | Snowflake COPY loader, run-manifest publisher, local demo |
| `sample_data/` | Small realistic CSVs (includes a duplicate re-send and an aged fail) |
| `tests/` | pytest suite for every money/share-moving rule |
| `.github/workflows/ci.yml` | pytest + compile + YAML + sqlfluff parse + demo smoke test |

## Run locally (no cloud needed)

```bash
python -m venv .venv && source .venv/bin/activate
pip install pytest pyyaml
PYTHONPATH=src pytest -q
PYTHONPATH=src python scripts/run_local_demo.py
```

The demo runs settlement-fail detection, cash forecast and NAV over
`sample_data/` and prints the aged fail (T-1004, 13 days) it finds.

Optional local Airflow: `docker compose up` → http://localhost:8080

## Deploy

1. **S3**: create the bucket with `landing/ raw/ curated/ quarantine/`
   prefixes, versioning on, lifecycle: landing → IA after 90 days.
2. **Snowflake**: run `snowflake/01_*.sql`, create the storage integration
   (commented template in `02_*.sql`), run `02_*.sql` and `03_*.sql`,
   resume the merge task.
3. **dbt**: copy `dbt/profiles.yml.example` to `~/.dbt/profiles.yml`,
   credentials from your secret manager via env vars, then `dbt build`.
4. **Airflow**: deploy `airflow/dags/` + `spark_jobs/` + `scripts/` +
   `dbt/` to the worker image, set `CUSTODY_S3_BUCKET`,
   `SNOWFLAKE_*`, `CUSTODY_ALERT_EMAIL`. Spark runs on EMR/Glue/Dataproc
   via `spark-submit` (swap the BashOperator for your Spark operator).

## Design decisions

- **Idempotency everywhere.** Re-running a business date overwrites its S3
  partition, delete+COPYs its Snowflake partition, and rebuilds marts.
  Backfills and restatements are the same operation as a normal run.
- **Versioned trades.** Corrections arrive as `version+1`; dedupe keeps the
  max version per `trade_id` in Spark, in the Snowflake MERGE, and in dbt
  staging — three layers, one rule, specified by `custody.transforms`.
- **Quarantine, don't drop.** Invalid rows land in `quarantine/` with a
  reason; the job fails only above a 1% bad-row ratio (broken file signal).
- **Explicit schemas.** Spark never infers types from custodian files.
- **Late-arriving trades** are accepted, flagged `is_late_arriving`, and
  restate their trade-date partition on the next backfill.
- **Money is Decimal** end to end (`NUMBER(18,4)` / `Decimal`), never float.
- **Secrets** come from env vars / secret manager only. None in this repo.

## Reconciliation & controls

- **Positions**: opening + cumulative signed trade quantity vs custodian
  reported — breaks surface in `custody.transforms.reconcile_positions`
  and the dbt singular test `assert_positions_reconcile_to_trades`.
- **Settlement fails**: executed, unsettled, past settle date, aged
  1-3 / 4-7 / 8-30 / 30+ days (`fct_settlement_fails`); a dbt test fails
  the build if any fail exceeds 30 days unworked.
- **Cash forecast**: opening balance + settling trade cash over 7 days,
  `SHORTFALL` flag before an account overdraws (`fct_cash_forecast`).
- **NAV & concentration**: securities + cash per account; single-name
  flags at 10% (WATCH) and 25% (CONCENTRATED).
- **Freshness**: dbt source freshness warns at 26h, errors at 50h.
- **Quality gates**: CUSIP format, positive quantity, settle ≥ trade date,
  side domain — enforced in Spark and mirrored in `custody.quality`.

## Failure handling

Airflow retries each task 3× with exponential backoff, emails on failure,
and enforces a 3-hour SLA. S3 sensors reschedule instead of holding worker
slots. A failed quality gate stops the pipeline before marts publish; the
run manifest in `manifests/` is only written after gates pass, so
downstream consumers never read a half-loaded date.
