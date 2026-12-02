# Dashboard guide

The versioned export is [Places Ratings.lvdash.json](../Dashboards/Places%20Ratings.lvdash.json). It contains dataset SQL, page layout, widgets and filters. It does not contain landing responses or replace a backup of Delta tables.

## Pages

| Page | Purpose |
|---|---|
| Overview | Run-level KPI cards for observed businesses, review coverage, median review count and missing review counts, plus category, coverage and rating/review visuals |
| Business Explorer | Searchable establishment directory with category, study area, review band, rating, website availability and business-status filters |
| Reputation & Digital Presence | Reported website, phone and hours coverage, and mean business rating by price level |
| Segment & Geography | Reviewed-business counts by primary category and study zone, with a category-zone metric table |
| Price & Review Depth | Categories with at least 10 reviews and rating/review metrics by ordinal price group |
| Hours & Search Coverage | Detected search-category coverage diagnostics and regular opening-period detail |
| Run Comparison | Run-level business and review-coverage comparison across every available extraction; independent from the single-run selector |

The Overview page includes a single-select run filter populated dynamically from `semantic.v_run_summary`. It passes the selected `run_id` to the single-run reports; with no selection, they use the latest numeric run, falling back to a legacy run if no numeric run exists. The Run Comparison page intentionally includes all runs. Search-category metrics overlap because one business can appear in several retrieval categories; do not add those counts together.

## Analytical interpretation

- Use observed/sample language in titles and captions. The source is a purposive search sample, not a census of the city market.
- Use `v_business_explorer` for metrics that count each business snapshot once. Use detected-category metrics only to diagnose search coverage.
- Review coverage is the share with `review_count > 0`; missing counts remain distinct from zero.
- Review counts are cumulative snapshots, not new reviews per time period. Do not sum them across runs.
- Price level is ordinal and not a monetary amount. Compare ratings with subgroup sizes and reporting coverage visible.
- Website, phone and opening-hour flags describe information reported by the source, not independently verified absence.
- Opening intervals use the business's local time. `is_open_24_hours` marks the all-day representation.
- The directory omits Maps and review-action URL columns because they are not needed for its analytical workflow.

## Import and access

1. From the Databricks dashboards listing, choose **Import dashboard from file** and select the `.lvdash.json` export.
2. Choose an available SQL warehouse. The importing identity needs access to the referenced Gold semantic views.
3. Confirm `src/ETL/semantic/07_places_semantic_build.py` has run after Gold, then run the dashboard datasets. Verify the selector lists available runs, inspect all seven pages, and confirm Run Comparison shows every run.
4. Publish only after validating the draft. Publication and granting access are separate actions; a GitHub repository link does not give readers access to Databricks tables.

To replace an existing draft, use **File actions > Replace**. Review the imported draft before republishing. The export is the dashboard configuration; a published dashboard may lag behind a newly committed export. See the [official import/export guide](https://docs.databricks.com/aws/en/dashboards/automate/import-export).

## Baseline acceptance checks

With `baseline_001` selected in the run filter:

- Businesses identified: **1,314**.
- Businesses with unreported review counts: **303**.
- Restaurants: **598**.
- Cafes + Sopocachi: **111**.
- Bars & Pubs review coverage: approximately **83.52%**.
- The business-status filter offers OPERATIONAL / CLOSED_TEMPORARILY as returned by the dataset.
- Switch the run selector to another available run to confirm every page updates; detected-category totals can overlap.

The export has been checked structurally, not rendered in a live Databricks session. Import and verify before replacing a published dashboard.

## Portfolio evidence

Use actual screenshots of each published page with filters clearly visible. Do not present a recreated mockup as an executed dashboard. Include a screenshot or a short demo in the GitHub case study when available; a workspace-only URL is not a public portfolio demo.
