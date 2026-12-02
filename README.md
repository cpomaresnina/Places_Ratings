# Places Ratings — Business Discovery Lakehouse

A personal Data Engineering project that turns Google Places API responses into a business explorer for selected commercial areas of La Paz and El Alto, Bolivia.

**Python ingestion → Amazon S3 landing → Spark SQL / Delta Lake → dimensional Gold model → Databricks AI/BI dashboard.**

The business motivation is to investigate segments for a possible NFC review-capture service. This repository implements the data foundation and exploratory analysis; it does not implement the NFC product or establish willingness to pay.

## Current result

| Validated baseline | Result |
|---|---:|
| Extraction | `baseline_001`, collected November 9, 2026 |
| Planned discovery queries / saved responses | 315 / 315 |
| Business appearances across responses | 3,272 |
| Distinct establishments / consolidated snapshots | 1,314 |
| Establishments with a reported review count greater than zero | 1,011 |
| Establishments with an unreported review count | 303 |
| Gold dimensions / fact tables / bridges | 8 / 1 / 1 |
| Dashboard pages | 8 |

Figures above come from executed outputs reviewed during project development. The repository includes code and dashboard configuration, not the underlying response files. The dashboard was published in the author's Databricks workspace; access to that workspace is required to view it there.

## Business question

Are cafés and restaurants the strongest segments to explore for a service that helps businesses collect Google reviews?

The analysis separates three questions:

1. **Presence:** what percentage of sampled establishments has at least one reported review?
2. **Volume:** how many reviews do establishments have, using medians and distributions alongside means?
3. **Observed prospect pool:** how many establishments meet explicit exploratory criteria?

The findings changed the initial assumption. Bars and pubs lead the main-category comparison in reported review coverage (83.52%) and median review count (14.5). Restaurants provide the largest observed pool: 481 establishments with reviews. Restaurants and cafés together account for 694 of the 1,011 establishments with reviews in this sample. This supports further commercial investigation, not a claim of validated NFC demand.

## Architecture

```mermaid
flowchart LR
    A[Google Places API] --> B[Python collector]
    B --> C[JSON responses and manifest\nS3 landing via Unity Catalog Volume]
    C --> D[Bronze\nOne row per query response]
    D --> E[Silver preparation\nOne row per appearance]
    E --> F[Consolidated Silver\nOne row per run and place ID]
    F --> G[Gold\nDimensions, facts and category bridge]
    G --> H[Semantic layer\nConsumer-facing views]
    H --> I[Databricks AI/BI dashboard]
```

S3 is used for landing. Bronze, Silver and Gold are managed Delta tables in Databricks. An independent backup of landing is still pending; managed tables are not described as an S3-independent raw-data backup.

## Engineering decisions

- **Resumable ingestion:** query identities and a frozen run manifest track completed requests. Each successful response is persisted and read back before advancing. This is not a claim of exactly-once external API calls.
- **Explicit grains:** API responses, business appearances and consolidated establishments are different entities. Query overlap must not give repeatedly detected establishments extra statistical weight.
- **Deterministic consolidation:** select the latest whole observation per `(run_id, place_id)` with stable tie-breakers, preserving retrieval memberships as arrays.
- **Idempotent Delta loads:** MERGE keys prevent duplicate inserts on reruns. Content checks detect unexpected changes to previously loaded snapshots.
- **SQL transformations:** parsing, expansion, windows, joins and aggregation use Spark SQL. Python handles API ingestion; this implementation does not depend on PySpark DataFrame transformations.
- **Missing-data semantics:** NULL, explicit zero and explicit false remain distinct. `with_reviews` means `review_count > 0`, not favorable sentiment or a rating threshold.
- **Dimensional modeling:** a snapshot fact preserves capture metrics; SCD1 business descriptions, an SCD0 calendar and a category bridge support analysis without returning to Silver.

## Repository guide

| Location | Purpose |
|---|---|
| [Scope](docs/scope.md) | Business question, sampling and exclusions |
| [Execution guide](docs/runbook.md) | Prerequisites, execution order, reruns and future runs |
| [Data dictionary](docs/data_dictionary.md) | Grains, identities, metrics and denominators |
| [Gold model](docs/gold_model.md) | Dimensions, fact, bridge and historical behavior |
| [Baseline findings](docs/baseline_results.md) | Final main-category results and interpretation |
| [Dashboard guide](docs/dashboard.md) | Import, filters, validation and access |
| [Job orchestration](jobs/README.md) | Current workflow and how to version the workspace-created job |
| [Review and remaining work](docs/project_review.md) | Review evidence and prioritized follow-up |
| [Portfolio case study](portfolio/places_ratings_case_study.md) | Project presentation for GitHub |
| `config/places_baseline.json` | Current baseline definition |
| `src/DDL/` | Databricks notebooks for catalog schemas and persistent table definitions, organized by layer |
| `src/DDL/landing/00_places_landing_setup.ipynb` | One-time storage setup when landing resources are not configured |
| `src/ETL/landing/01_places_landing_ingestion.py` | Optional baseline collection; uses Python helpers from `landing/helpers/` |
| `src/ETL/bronze/02_places_bronze_load.py` | Load original responses into Bronze; invokes its DDL notebook |
| `src/ETL/silver/03_places_silver_prepare.py` | Prepare temporary Silver observation views; invoked by the Silver load notebook |
| `src/ETL/silver/04_places_silver_eda.py` | Optional exploratory analysis; not part of scheduled orchestration |
| `src/ETL/silver/05_places_silver_load.py` | Consolidate and load Silver business snapshots |
| `src/ETL/gold/06_places_gold_load.py` | Build and reconcile Gold dimensions, facts and bridge; invokes Gold DDL |
| `src/ETL/semantic/07_places_semantic_build.py` | Create semantic schema, refresh analytical views and run reports after Gold |
| `jobs/` | Job workflow documentation and Databricks bundle YAML definitions |
| [Dashboard export](Dashboards/Places%20Ratings.lvdash.json) | Importable eight-page dashboard definition |

Earlier trial collectors and their configurations have been removed from the active tree. The numbered ETL files identify pipeline stages; helper modules and optional EDA are not scheduled as independent production tasks.

## Run it

This is a Databricks project, not a standalone Python application. See the [execution guide](docs/runbook.md) for storage access, secret configuration and the exact order.

The current Lakeflow Job in Databricks orchestrates Landing, Bronze, Silver, Gold, Semantic and dashboard refresh. The Silver load invokes `03_places_silver_prepare.py` in the same notebook session; `04_places_silver_eda.py` is for manual exploration, and `00_places_landing_setup.ipynb` is a one-time prerequisite when storage is not configured. The workspace job still needs its generated YAML resource added to `jobs/` before bundle-based changes can be source-controlled; see [Job orchestration](jobs/README.md).

## Limitations and next steps

- The discovery design is a purposive sample, not a census. Nearby Search can return at most 20 places per request; overlapping searches do not guarantee exhaustive coverage. [API documentation](https://developers.google.com/maps/documentation/places/web-service/nearby-search).
- Study area is attributed from detected search nuclei, not verified administrative boundaries. Calacoto uses three nuclei; raw zone counts are not directly comparable market-size estimates.
- A single baseline cannot demonstrate growth or the causal impact of NFC.
- Price is reported for only 404 businesses; 62 businesses remain unclassified by the initial primary-type mapping.
- Live API calls are disabled in notebook source. Credentials belong in Databricks Secrets; source-response files are not included in Git.
- **Pending:** versioning the existing workspace job as a bound bundle resource, an independent landing backup, and live workspace validation of the new business-rating history page.

## Stack

Databricks Free Edition · Python · Google Places API (New) · Amazon S3 · Unity Catalog · Spark SQL · Delta Lake · Git/GitHub · Databricks AI/BI Dashboards.
