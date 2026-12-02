# Execution guide

## Environment and prerequisites

The pipeline runs in Databricks with Unity Catalog and access to a SQL execution environment. It is not runnable end to end from a local Python interpreter. The code uses Python standard-library modules and `requests` for collection; install `requests` in the notebook environment if it is not already available.

Required objects:

- Catalog `places_ratings`.
- Landing schema and external Volume `places_ratings.landing.source_files`.
- Accessible configured landing path, currently `/Volumes/places_ratings/landing/source_files`.
- For new collection only: a Google Cloud project with Places API enabled, its billing configuration, and an API key stored in the configured Databricks secret scope/key. Secret names in configuration are references, not credential values.
- For S3 setup: a storage credential and external location authorized for your own bucket/prefix. Adapt `00_places_landing_setup.ipynb` to your environment; this repository cannot grant access to the author's bootcamp bucket.

Bronze, Silver and Gold schemas/tables are created by layer-specific DDL notebooks invoked from their ETL notebooks. The separate semantic ETL notebook creates the semantic schema and refreshes its views after Gold reconciles. The storage setup notebook does not provision Google Cloud or AWS IAM.

## Choose one execution path

| Starting point | What to run |
|---|---|
| Existing verified Gold tables | Import the dashboard and query Gold; no collection required |
| Existing verified baseline files in landing | Bronze → consolidated Silver load → Gold → Semantic → dashboard |
| No source responses | Provision your storage and secret, inspect the plan, collect a baseline, then run the transformations |

The repository intentionally does not include the author's landing JSON. Importing the repository alone will not recreate the sample figures.

## DDL preflight

When setting up the catalog before ETL, run the DDL notebooks in this order:

1. `src/DDL/landing/00_places_landing_setup.ipynb` (only if the catalog, external location and volume are not already configured; adapt the storage credential and bucket path first).
2. `src/DDL/bronze/03_places_bronze_ddl.py`.
3. `src/DDL/silver/06_places_silver_ddl.py`.
4. `src/DDL/gold/07_places_gold_ddl.py`.
5. `src/DDL/semantic/08_places_semantic_ddl.py`.

The Bronze, Silver and Gold table definitions are standalone and do not require ETL temporary views. They create empty tables; the ETL notebooks can invoke the same `IF NOT EXISTS` DDL again. The semantic DDL creates its schema and is invoked by the separate semantic build notebook. `IF NOT EXISTS` does not migrate an existing incompatible schema, so inspect any pre-existing table before loading data.

The current Gold model adds opening-hours dimensions and changes the fact schema. If Gold tables from the earlier model already exist in Databricks, plan a migration or rebuild before running the current Gold ETL; the DDL will not convert those tables automatically.

If the Gold ETL stops at `immutable_fact_check`, run `src/migrations/001_reset_legacy_gold_fact.py` once, then rerun `src/ETL/gold/06_places_gold_load.py` from the beginning. The migration is guarded to run only when legacy-only fact columns are present. It removes the old derived fact and its semantic views; Silver snapshots remain available to rebuild them. Never include the migration notebook in a recurring job.

## Current baseline order

1. **Setup, if necessary:** `src/DDL/landing/00_places_landing_setup.ipynb`. Review resource names before execution.
2. **Collection, only if necessary:** `src/ETL/landing/01_places_landing_ingestion.py`. It finds `config/places_baseline.json` from the Git folder and imports `src/ETL/landing/helpers`. The `run_mode` widget defaults to `REFRESH_EXISTING`, which makes no calls and writes no files. For a new collection, choose `NEW_BASELINE` and set `generate_new_run_id=true`; the notebook assigns the next numeric ID (`1`, `2`, `3`, ...). In the Lakeflow Job, Landing publishes that ID as a task value for Bronze and Silver.
3. Inspect planned/completed/pending queries, invalid files and duplicate query responses. The current configuration plans 315 requests and allows up to 315 per execution. For a one-call pilot, set `max_calls_per_run` to 1. To resume an incomplete collection, keep `NEW_BASELINE`, set `generate_new_run_id=false`, enter the printed ID and rerun.
4. Each successful response is saved under `baselines/<run_id>/observed/...` with a run manifest. The `NEW_BASELINE` mode stops on an incomplete run so Bronze and Silver cannot load partial input.
5. Run `src/ETL/bronze/02_places_bronze_load.py` with the selected `run_id`. It invokes `src/DDL/bronze/03_places_bronze_ddl.py`; the source path, response count and version checks come from that run's manifest.
6. For optional exploratory review, run `src/ETL/silver/04_places_silver_eda.py`. Its `%run "./03_places_silver_prepare"` builds temporary views in the same session.
7. Run `src/ETL/silver/05_places_silver_load.py` with the same `run_id`. It invokes `03_places_silver_prepare.py` in the same session and runs `src/DDL/silver/06_places_silver_ddl.py` before loading only that run into `places_ratings.silver.business_snapshots`.
8. Run `src/ETL/gold/06_places_gold_load.py`. It reads all persisted Silver runs, invokes `src/DDL/gold/07_places_gold_ddl.py`, and reconciles dimensions, facts and bridge rows. It does not create semantic views.
9. Run `src/ETL/semantic/07_places_semantic_build.py` without a `run_id` parameter. It invokes `src/DDL/semantic/08_places_semantic_ddl.py`, refreshes all-run analytical views, including business-rating history, and runs reports across all runs.
10. For a new dashboard version, replace/import `Dashboards/Places Ratings.lvdash.json`, review all eight pages and publish it. For each data run, the final Dashboard task refreshes the published dashboard after Semantic.

The current Lakeflow Job orchestrates Landing ingestion -> Bronze load -> Silver load -> Gold load -> Semantic build -> Dashboard refresh. Landing defaults to a no-call refresh; override job parameters for a new baseline. Task values pass the automatically selected ID to Bronze and Silver. Silver invokes its preparation notebook; EDA remains optional and manual. See [`jobs/README.md`](../jobs/README.md) for bringing the workspace job under bundle source control.

## Expected reconciliation for baseline_001

| Stage | Expected result |
|---|---:|
| Landing / Bronze | 315 distinct saved query responses |
| Valid empty query responses | 7 |
| Temporary Silver observations | 3,272 appearances |
| Consolidated Silver / Gold fact | 1,314 establishments |
| Source appearances accounted for | 3,272 |
| Businesses with unreported review count | 303 |

Assertions return NULL on success and throw an error on failure. Stop on an error; do not skip a check merely to complete the notebook. A response with an empty places array is valid and remains represented in Bronze.

## Reruns and interruptions

- Keep the same run ID and definition when resuming collection. The manifest rejects changed selection definitions. Call limits and delays may change.
- Run one collector at a time. Persisting/read-back and resume logic reduce repeat work; they do not guarantee exactly-once billing after network or storage failures.
- No automatic API retry/backoff policy is implemented. Investigate a failure and inspect persistence before retrying.
- Repeated immutable baseline loads should insert zero Bronze, Silver, fact or bridge rows. SCD1 dimension descriptions may update if genuinely newer/different input is supplied.
- A notebook is not a transaction across all its tables. After interruption, rerun from the beginning and require reconciliation.
- Recreating a temporary view does not erase a Delta table. Do not use routine DROP or CREATE OR REPLACE TABLE to bypass immutable-content errors.

## New baselines and transformation-only reruns

The Bronze and Silver loaders accept a `run_id`, verify its landing manifest and process only that run. Gold reconciles all persisted Silver runs. Semantic views include all runs and are rebuilt after Gold; they do not reload data. Use these modes in the Lakeflow Job:

- **`NEW_BASELINE`:** set `generate_new_run_id=true` to allocate the next numeric run ID. Landing makes API calls and freezes the selection definition in its manifest. The job passes the published ID to Bronze and Silver, then reconciles Gold, rebuilds Semantic and refreshes the dashboard. If collection stops early, set ID generation to false and resume with the same ID; downstream preflight checks reject incomplete input.
- **`REFRESH_EXISTING`:** select an existing run ID and skip collection. The job runs Bronze and Silver against its saved landing files, then Gold, Semantic and dashboard refresh. Insert-only MERGEs normally add zero rows when data and rules match. They do not erase or silently repair changed rows; immutable-content errors require investigation.

Before a new baseline, verify field-mask and selection changes deliberately, keep old run folders, and confirm Gold date dimension covers the collection timestamp (currently 2026-2031). Standard dashboard pages show the latest numeric run; Run Comparison and Business Rating History span all runs. Compare like-for-like establishments and sampling definitions before calculating growth; rating change alone does not establish an NFC effect.

## Storage continuity

Landing is in the temporary bootcamp S3 allocation. The Delta tables are managed by Databricks. An independent export of verified landing responses and the manifest is still required before S3 access expires. The dashboard JSON backs up configuration, not source data or table contents.
