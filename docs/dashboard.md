# Dashboard guide

The versioned export is [Places Ratings.lvdash.json](../Dashboards/Places%20Ratings.lvdash.json). It contains dataset SQL, page layouts, visualizations and field filters. It does not contain Landing responses or Delta table backups.

## Pages

| Page | Scope and purpose |
|---|---|
| Overview | Current latest numeric run: business sample size, review coverage, missing review counts and category summaries |
| Business Explorer | Searchable directory for the current latest numeric run |
| Reputation & Digital Presence | Current latest run: reported website, phone and hours coverage and ratings by price level |
| Segment & Geography | Current latest run: reviewed-business metrics by category and study zone |
| Price & Review Depth | Current latest run: review-depth and price-level analysis |
| Hours & Search Coverage | Current latest run: detected-category coverage and opening-period details |
| Business Before & Now | Per-business first-versus-latest rating and review-count comparison for businesses seen in multiple runs |
| Business Rating History | Rating observations across runs, with a business field filter, line chart and change-detail table |

There is no `run_id` SQL parameter or run selector. The single-run pages resolve the latest numeric run in their dataset queries. Business Before & Now and Business Rating History read all runs.

## Business before and now

The Semantic notebook publishes `semantic.v_business_run_comparison`, matching snapshots by stable business key and retaining businesses observed in at least two runs. **Before** means that business's first observed run; **now** means its latest observed run. The page's table shows both snapshots for every matched business, with its rating, cumulative review count, and first-to-latest changes. Missing values remain null. The page is empty until at least two runs have been loaded.

Use the **Business (name | Place ID)** filter to focus the two line charts on one business. With no selection, they show the matched cohort's average rating and average reported review count at the first and latest snapshots. Rating and review count use separate charts because their scales differ. Review-count changes are differences between cumulative snapshots, not a count of newly posted reviews.

## Business rating history

The Semantic notebook publishes `semantic.v_business_rating_history`, one row per business and run where a rating was reported. The chronological run sequence uses extraction start times. The view calculates change versus the previous rated observation and versus the business's first rated observation.

On the Business Rating History page, use the **Business (name | Place ID)** field filter to focus the line chart and table on one establishment. With no selection, the chart shows the sample's average rating by run. With one business selected, the line shows that business's rating. The detail table shows the run ID, rating changes and review count for that business. A run with no reported rating has no point; the dashboard does not interpolate missing ratings.

This is a regular field filter, not a SQL parameter. The history view and dashboard dataset include every run.

## Analytical interpretation

- Use observed/sample language in titles and captions. The source is a purposive search sample, not a census of the city market.
- Use `v_business_explorer` for metrics that count each business snapshot once. Use detected-category metrics only to diagnose search coverage; categories overlap.
- Review counts are cumulative snapshots, not new reviews per time period. Do not sum them across runs.
- A rating change is observed change in Google's reported business rating between available snapshots. It is not the count or sentiment of new reviews.
- Review coverage is the share with `review_count > 0`; missing counts remain distinct from zero.
- Price level is ordinal and not a monetary amount. Compare ratings with subgroup sizes and reporting coverage visible.
- Website, phone and opening-hour flags describe information reported by the source, not independently verified absence.
- Opening intervals use the business's local time. `is_open_24_hours` marks the all-day representation.

## Import and refresh

1. In the Databricks dashboard list, choose **Import dashboard from file** and select the `.lvdash.json` export. To update an existing draft, use **File actions > Replace**.
2. Select an available SQL warehouse and confirm the importing identity can query the referenced Semantic views.
3. Run `src/ETL/semantic/07_places_semantic_build.py` after Gold so the business history and matched-comparison views exist.
4. Review all eight pages and publish the validated draft. Publication and granting access are separate actions; a GitHub repository link does not give dashboard viewers access to Databricks data.
5. The pipeline's final Dashboard task refreshes the published dashboard after Semantic. For a manual refresh, use the refresh control in the published dashboard.

The exported file is the dashboard definition; a workspace dashboard may not reflect a new repository export until it is replaced and republished. See the [official import/export guide](https://docs.databricks.com/aws/en/dashboards/automate/import-export).

## Historical baseline reference

The original `baseline_001` sample produced 1,314 consolidated businesses, including 303 with unreported review counts. These are historical acceptance values for that sample, not expected totals for later runs.

The dashboard export is structurally checked in the repository, but it must be rendered and reviewed in the Databricks workspace after replacement or republishing.
