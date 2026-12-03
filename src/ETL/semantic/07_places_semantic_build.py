# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Places — Semantic views and reports
# MAGIC Run after Gold has reconciled its physical tables. This notebook creates the semantic schema,
# MAGIC publishes all consumer-facing views, then runs analytical checks across all Gold runs.
# MAGIC It makes no API calls, reads no Landing files and writes no Gold tables.

# COMMAND ----------

# MAGIC %run "../../DDL/semantic/08_places_semantic_ddl"

# COMMAND ----------

# MAGIC %md
# MAGIC The semantic views and analytical checks below include all runs in Gold.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Publish the business-snapshot contract without exposing technical hashes or file paths.
# MAGIC CREATE OR REPLACE VIEW places_ratings.semantic.v_business_explorer AS
# MAGIC SELECT
# MAGIC   f.business_key, f.extraction_key, e.run_id, b.place_id,
# MAGIC   b.business_name, b.primary_type, b.formatted_address, b.latitude, b.longitude,
# MAGIC   f.date_key, d.calendar_date AS observation_date,
# MAGIC   f.primary_category_key, c.category_name AS primary_category_name,
# MAGIC   f.price_level_key, p.price_level_name, p.price_order,
# MAGIC   f.zone_key, z.zone_name, z.city_name AS assigned_zone_city,
# MAGIC   f.opening_hours_key,
# MAGIC   h.opening_hours_status, h.period_count AS opening_period_count,
# MAGIC   (h.opening_hours_status <> 'NOT_REPORTED') AS has_opening_hours,
# MAGIC   f.rating, f.review_count, f.business_status,
# MAGIC   f.website_uri, f.national_phone_number,
# MAGIC   f.google_maps_uri, f.write_review_uri, f.reviews_uri,
# MAGIC   f.pure_service_area_business,
# MAGIC   f.has_website, f.has_phone, f.has_rating, f.has_review_count,
# MAGIC   f.has_price_level, f.has_write_review_link,
# MAGIC   f.source_observation_count, f.first_observed_at_utc, f.last_observed_at_utc,
# MAGIC   f.selected_extracted_at_utc,
# MAGIC   e.started_at_utc, e.finished_at_utc,
# MAGIC   CASE
# MAGIC     WHEN f.review_count IS NULL THEN 7
# MAGIC     WHEN f.review_count = 0 THEN 1
# MAGIC     WHEN f.review_count <= 10 THEN 2
# MAGIC     WHEN f.review_count <= 50 THEN 3
# MAGIC     WHEN f.review_count <= 200 THEN 4
# MAGIC     WHEN f.review_count <= 1000 THEN 5
# MAGIC     ELSE 6
# MAGIC   END AS review_count_band_order,
# MAGIC   CASE
# MAGIC     WHEN f.review_count IS NULL THEN '07 - Not reported'
# MAGIC     WHEN f.review_count = 0 THEN '01 - No reviews'
# MAGIC     WHEN f.review_count <= 10 THEN '02 - 1–10'
# MAGIC     WHEN f.review_count <= 50 THEN '03 - 11–50'
# MAGIC     WHEN f.review_count <= 200 THEN '04 - 51–200'
# MAGIC     WHEN f.review_count <= 1000 THEN '05 - 201–1,000'
# MAGIC     ELSE '06 - Over 1,000'
# MAGIC   END AS review_count_band,
# MAGIC   CASE WHEN f.review_count > 0 THEN 1.0 ELSE 0.0 END AS with_reviews_flag,
# MAGIC   CASE WHEN f.review_count IS NULL THEN 1 ELSE 0 END AS missing_review_count_flag,
# MAGIC   CASE WHEN f.has_website THEN 1.0 ELSE 0.0 END AS website_reported_flag,
# MAGIC   CASE WHEN f.has_phone THEN 1.0 ELSE 0.0 END AS phone_reported_flag,
# MAGIC   CASE WHEN h.opening_hours_status <> 'NOT_REPORTED' THEN 1.0 ELSE 0.0 END AS hours_reported_flag,
# MAGIC   (CASE WHEN f.has_website THEN 1 ELSE 0 END
# MAGIC     + CASE WHEN f.has_phone THEN 1 ELSE 0 END) AS reported_contact_channel_count,
# MAGIC   CASE
# MAGIC     WHEN f.has_website AND f.has_phone THEN 'Website and phone'
# MAGIC     WHEN f.has_website THEN 'Website only'
# MAGIC     WHEN f.has_phone THEN 'Phone only'
# MAGIC     ELSE 'No reported contact channel'
# MAGIC   END AS reported_contact_channel_group,
# MAGIC   f.classification_rule_version, f.zone_rule_version
# MAGIC FROM places_ratings.gold.fact_business_snapshot AS f
# MAGIC JOIN places_ratings.gold.dim_business AS b ON f.business_key = b.business_key
# MAGIC JOIN places_ratings.gold.dim_extraction AS e ON f.extraction_key = e.extraction_key
# MAGIC JOIN places_ratings.gold.dim_date AS d ON f.date_key = d.date_key
# MAGIC JOIN places_ratings.gold.dim_category AS c ON f.primary_category_key = c.category_key
# MAGIC JOIN places_ratings.gold.dim_zone AS z ON f.zone_key = z.zone_key
# MAGIC JOIN places_ratings.gold.dim_price_level AS p ON f.price_level_key = p.price_level_key
# MAGIC JOIN places_ratings.gold.dim_opening_hours AS h ON f.opening_hours_key = h.opening_hours_key;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Track reported business ratings across every chronologically ordered run.
# MAGIC CREATE OR REPLACE VIEW places_ratings.semantic.v_business_rating_history AS
# MAGIC WITH run_timeline AS (
# MAGIC   SELECT run_id, MIN(started_at_utc) AS run_started_at_utc
# MAGIC   FROM places_ratings.semantic.v_business_explorer
# MAGIC   GROUP BY run_id
# MAGIC ), ordered_runs AS (
# MAGIC   SELECT run_id, run_started_at_utc,
# MAGIC     ROW_NUMBER() OVER (ORDER BY run_started_at_utc, run_id) AS run_sequence
# MAGIC   FROM run_timeline
# MAGIC ), rated_observations AS (
# MAGIC   SELECT business.run_id, runs.run_sequence, runs.run_started_at_utc,
# MAGIC     business.business_key, business.place_id, business.business_name,
# MAGIC     concat(COALESCE(business.business_name, 'Name not reported'), ' | ', business.place_id)
# MAGIC       AS business_selector,
# MAGIC     business.rating, business.review_count,
# MAGIC     LAG(business.rating) OVER (
# MAGIC       PARTITION BY business.business_key ORDER BY runs.run_sequence
# MAGIC     ) AS previous_rating,
# MAGIC     FIRST_VALUE(business.rating) OVER (
# MAGIC       PARTITION BY business.business_key ORDER BY runs.run_sequence
# MAGIC       ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
# MAGIC     ) AS first_observed_rating
# MAGIC   FROM places_ratings.semantic.v_business_explorer AS business
# MAGIC   JOIN ordered_runs AS runs ON business.run_id = runs.run_id
# MAGIC   WHERE business.rating IS NOT NULL
# MAGIC )
# MAGIC SELECT run_id, run_sequence, run_started_at_utc, business_key, place_id, business_name,
# MAGIC   business_selector, rating, previous_rating,
# MAGIC   rating - previous_rating AS rating_change_from_previous_observation,
# MAGIC   first_observed_rating,
# MAGIC   rating - first_observed_rating AS rating_change_since_first_observation,
# MAGIC   review_count
# MAGIC FROM rated_observations;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Match businesses across runs and expose their first and latest snapshots side by side.
# MAGIC CREATE OR REPLACE VIEW places_ratings.semantic.v_business_run_comparison AS
# MAGIC WITH ordered_snapshots AS (
# MAGIC   SELECT business_key, place_id, business_name, run_id, started_at_utc, rating, review_count,
# MAGIC     ROW_NUMBER() OVER (
# MAGIC       PARTITION BY business_key
# MAGIC       ORDER BY started_at_utc, TRY_CAST(run_id AS BIGINT), run_id
# MAGIC     ) AS first_run_rank,
# MAGIC     ROW_NUMBER() OVER (
# MAGIC       PARTITION BY business_key
# MAGIC       ORDER BY started_at_utc DESC, TRY_CAST(run_id AS BIGINT) DESC, run_id DESC
# MAGIC     ) AS latest_run_rank
# MAGIC   FROM places_ratings.semantic.v_business_explorer
# MAGIC ), run_counts AS (
# MAGIC   SELECT business_key, COUNT(*) AS observed_run_count
# MAGIC   FROM places_ratings.semantic.v_business_explorer
# MAGIC   GROUP BY business_key
# MAGIC ), first_snapshots AS (
# MAGIC   SELECT * FROM ordered_snapshots WHERE first_run_rank = 1
# MAGIC ), latest_snapshots AS (
# MAGIC   SELECT * FROM ordered_snapshots WHERE latest_run_rank = 1
# MAGIC )
# MAGIC SELECT current_snapshot.business_key, current_snapshot.place_id, current_snapshot.business_name,
# MAGIC   concat(COALESCE(current_snapshot.business_name, 'Name not reported'), ' | ', current_snapshot.place_id)
# MAGIC     AS business_selector,
# MAGIC   counts.observed_run_count,
# MAGIC   initial_snapshot.run_id AS first_run_id,
# MAGIC   initial_snapshot.started_at_utc AS first_started_at_utc,
# MAGIC   initial_snapshot.rating AS first_rating,
# MAGIC   initial_snapshot.review_count AS first_review_count,
# MAGIC   current_snapshot.run_id AS latest_run_id,
# MAGIC   current_snapshot.started_at_utc AS latest_started_at_utc,
# MAGIC   current_snapshot.rating AS latest_rating,
# MAGIC   current_snapshot.review_count AS latest_review_count,
# MAGIC   current_snapshot.rating - initial_snapshot.rating AS rating_change,
# MAGIC   current_snapshot.review_count - initial_snapshot.review_count AS review_count_change
# MAGIC FROM run_counts AS counts
# MAGIC JOIN first_snapshots AS initial_snapshot
# MAGIC   ON counts.business_key = initial_snapshot.business_key
# MAGIC JOIN latest_snapshots AS current_snapshot
# MAGIC   ON counts.business_key = current_snapshot.business_key
# MAGIC WHERE counts.observed_run_count > 1;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Expose one scalar row per regular opening period without multiplying explorer facts.
# MAGIC CREATE OR REPLACE VIEW places_ratings.semantic.v_business_opening_hours_period AS
# MAGIC SELECT e.run_id, e.extraction_key, e.business_key, e.place_id, e.business_name,
# MAGIC   e.primary_category_key, e.primary_category_name, e.zone_key, e.zone_name,
# MAGIC   e.opening_hours_key, e.opening_hours_status, e.opening_period_count, p.period_index,
# MAGIC   p.open_day_of_week, p.open_hour, p.open_minute, p.open_date, p.open_truncated,
# MAGIC   CASE p.open_day_of_week
# MAGIC     WHEN 0 THEN 'Sunday' WHEN 1 THEN 'Monday' WHEN 2 THEN 'Tuesday'
# MAGIC     WHEN 3 THEN 'Wednesday' WHEN 4 THEN 'Thursday' WHEN 5 THEN 'Friday'
# MAGIC     WHEN 6 THEN 'Saturday'
# MAGIC   END AS open_day_name,
# MAGIC   format_string('%02d:%02d', p.open_hour, p.open_minute) AS open_time_local,
# MAGIC   p.close_day_of_week, p.close_hour, p.close_minute, p.close_date, p.close_truncated,
# MAGIC   CASE p.close_day_of_week
# MAGIC     WHEN 0 THEN 'Sunday' WHEN 1 THEN 'Monday' WHEN 2 THEN 'Tuesday'
# MAGIC     WHEN 3 THEN 'Wednesday' WHEN 4 THEN 'Thursday' WHEN 5 THEN 'Friday'
# MAGIC     WHEN 6 THEN 'Saturday'
# MAGIC   END AS close_day_name,
# MAGIC   CASE WHEN p.close_hour IS NOT NULL
# MAGIC     THEN format_string('%02d:%02d', p.close_hour, p.close_minute)
# MAGIC   END AS close_time_local,
# MAGIC   (p.open_day_of_week = 0 AND p.open_hour = 0 AND p.open_minute = 0
# MAGIC     AND p.close_day_of_week IS NULL AND p.close_hour IS NULL
# MAGIC     AND p.close_minute IS NULL) AS is_open_24_hours
# MAGIC FROM places_ratings.semantic.v_business_explorer AS e
# MAGIC JOIN places_ratings.gold.dim_opening_hours_period AS p
# MAGIC   ON e.opening_hours_key = p.opening_hours_key;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Publish detected-category memberships without querying Silver or reclassifying businesses.
# MAGIC CREATE OR REPLACE VIEW places_ratings.semantic.v_business_category_memberships AS
# MAGIC SELECT e.*, b.category_key AS detected_category_key, c.category_name AS detected_category_name
# MAGIC FROM places_ratings.semantic.v_business_explorer AS e
# MAGIC JOIN places_ratings.gold.bridge_business_category AS b
# MAGIC   ON e.business_key = b.business_key AND e.extraction_key = b.extraction_key
# MAGIC JOIN places_ratings.gold.dim_category AS c ON b.category_key = c.category_key;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Compare review presence, volume and observed pool size without treating missing counts as zero.
# MAGIC CREATE OR REPLACE VIEW places_ratings.semantic.v_category_metrics AS
# MAGIC WITH category_metrics AS (
# MAGIC SELECT run_id, primary_category_key, primary_category_name,
# MAGIC   COUNT(*) AS businesses,
# MAGIC   COUNT(rating) AS businesses_with_rating,
# MAGIC   COUNT(review_count) AS businesses_with_review_count,
# MAGIC   COUNT(*) - COUNT(review_count) AS businesses_missing_review_count,
# MAGIC   COUNT_IF(review_count > 0) AS businesses_with_reviews,
# MAGIC   COUNT_IF(review_count = 0) AS businesses_with_zero_reviews,
# MAGIC   ROUND(100.0 * COUNT(review_count) / COUNT(*), 2) AS pct_reporting_review_count,
# MAGIC   ROUND(100.0 * COUNT_IF(review_count > 0) / COUNT(*), 2) AS pct_with_reviews,
# MAGIC   ROUND(100.0 * COUNT_IF(review_count = 0) / COUNT(*), 2) AS pct_with_zero_reviews,
# MAGIC   ROUND(100.0 * (COUNT(*) - COUNT(review_count)) / COUNT(*), 2) AS pct_missing_review_count,
# MAGIC   ROUND(100.0 * COUNT_IF(review_count > 0) / NULLIF(COUNT(review_count), 0), 2)
# MAGIC     AS pct_with_reviews_among_reported,
# MAGIC   COUNT_IF(review_count >= 10) AS businesses_with_at_least_10_reviews,
# MAGIC   COUNT_IF(review_count >= 50) AS businesses_with_at_least_50_reviews,
# MAGIC   percentile_cont(0.5) WITHIN GROUP (ORDER BY review_count) AS median_review_count,
# MAGIC   ROUND(AVG(review_count), 2) AS mean_review_count,
# MAGIC   ROUND(AVG(rating), 2) AS mean_business_rating,
# MAGIC   percentile_cont(0.5) WITHIN GROUP (ORDER BY rating) AS median_business_rating,
# MAGIC   COUNT_IF(has_website) AS businesses_reporting_website,
# MAGIC   ROUND(100.0 * COUNT_IF(has_website) / COUNT(*), 2) AS pct_reporting_website,
# MAGIC   COUNT_IF(has_phone) AS businesses_reporting_phone,
# MAGIC   ROUND(100.0 * COUNT_IF(has_phone) / COUNT(*), 2) AS pct_reporting_phone,
# MAGIC   COUNT_IF(opening_hours_status <> 'NOT_REPORTED') AS businesses_reporting_hours,
# MAGIC   COUNT_IF(opening_hours_status = 'HAS_PERIODS') AS businesses_with_opening_periods,
# MAGIC   ROUND(100.0 * COUNT_IF(opening_hours_status <> 'NOT_REPORTED') / COUNT(*), 2)
# MAGIC     AS pct_reporting_hours
# MAGIC FROM places_ratings.semantic.v_business_explorer
# MAGIC GROUP BY run_id, primary_category_key, primary_category_name
# MAGIC )
# MAGIC SELECT *,
# MAGIC   ROUND(100.0 * businesses_with_reviews /
# MAGIC     NULLIF(SUM(businesses_with_reviews) OVER (PARTITION BY run_id), 0), 2)
# MAGIC     AS pct_of_run_businesses_with_reviews
# MAGIC FROM category_metrics;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Provide run-level KPIs with one row per extraction for overview cards and comparisons.
# MAGIC CREATE OR REPLACE VIEW places_ratings.semantic.v_run_summary AS
# MAGIC SELECT run_id,
# MAGIC   COUNT(*) AS businesses,
# MAGIC   SUM(source_observation_count) AS source_observations_represented,
# MAGIC   COUNT_IF(source_observation_count > 1) AS businesses_seen_in_multiple_queries,
# MAGIC   ROUND(AVG(source_observation_count), 2) AS mean_queries_per_business,
# MAGIC   COUNT(DISTINCT zone_key) AS represented_zones,
# MAGIC   COUNT_IF(business_status = 'OPERATIONAL') AS operational_businesses,
# MAGIC   COUNT_IF(business_status = 'CLOSED_TEMPORARILY') AS temporarily_closed_businesses,
# MAGIC   COUNT_IF(business_status = 'CLOSED_PERMANENTLY') AS permanently_closed_businesses,
# MAGIC   COUNT_IF(business_status IS NULL) AS businesses_missing_status,
# MAGIC   COUNT(rating) AS businesses_with_rating,
# MAGIC   ROUND(100.0 * COUNT(rating) / COUNT(*), 2) AS pct_reporting_rating,
# MAGIC   COUNT(review_count) AS businesses_with_review_count,
# MAGIC   COUNT_IF(review_count > 0) AS businesses_with_reviews,
# MAGIC   COUNT_IF(review_count = 0) AS businesses_with_zero_reviews,
# MAGIC   COUNT_IF(review_count IS NULL) AS businesses_missing_review_count,
# MAGIC   ROUND(100.0 * COUNT_IF(review_count > 0) / COUNT(*), 2) AS pct_with_reviews,
# MAGIC   ROUND(100.0 * COUNT_IF(review_count > 0) / NULLIF(COUNT(review_count), 0), 2)
# MAGIC     AS pct_with_reviews_among_reported,
# MAGIC   percentile_cont(0.5) WITHIN GROUP (ORDER BY review_count) AS median_review_count,
# MAGIC   percentile_cont(0.9) WITHIN GROUP (ORDER BY review_count) AS p90_review_count,
# MAGIC   ROUND(AVG(review_count), 2) AS mean_review_count,
# MAGIC   percentile_cont(0.5) WITHIN GROUP (ORDER BY rating) AS median_business_rating,
# MAGIC   ROUND(AVG(rating), 2) AS mean_business_rating,
# MAGIC   COUNT_IF(review_count >= 10) AS businesses_with_at_least_10_reviews,
# MAGIC   COUNT_IF(review_count >= 50) AS businesses_with_at_least_50_reviews,
# MAGIC   COUNT_IF(has_website) AS businesses_reporting_website,
# MAGIC   COUNT_IF(has_phone) AS businesses_reporting_phone,
# MAGIC   COUNT_IF(reported_contact_channel_count > 0) AS businesses_with_any_reported_contact,
# MAGIC   COUNT_IF(has_opening_hours) AS businesses_reporting_hours,
# MAGIC   COUNT_IF(opening_hours_status = 'HAS_PERIODS') AS businesses_with_opening_periods,
# MAGIC   COUNT_IF(has_price_level) AS businesses_with_specified_price_level,
# MAGIC   COUNT_IF(primary_category_key = 'unclassified') AS unclassified_businesses
# MAGIC FROM places_ratings.semantic.v_business_explorer
# MAGIC GROUP BY run_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Rank primary-category and zone combinations by sample size and review opportunity.
# MAGIC CREATE OR REPLACE VIEW places_ratings.semantic.v_category_zone_metrics AS
# MAGIC WITH segment_metrics AS (
# MAGIC   SELECT run_id, primary_category_key, primary_category_name, zone_key, zone_name,
# MAGIC     COUNT(*) AS businesses,
# MAGIC     COUNT_IF(business_status = 'OPERATIONAL') AS operational_businesses,
# MAGIC     COUNT_IF(review_count > 0) AS businesses_with_reviews,
# MAGIC     COUNT_IF(review_count = 0) AS businesses_with_zero_reviews,
# MAGIC     COUNT_IF(review_count IS NULL) AS businesses_missing_review_count,
# MAGIC     ROUND(100.0 * COUNT_IF(review_count > 0) / COUNT(*), 2) AS pct_with_reviews,
# MAGIC     ROUND(100.0 * COUNT_IF(review_count > 0) / NULLIF(COUNT(review_count), 0), 2)
# MAGIC       AS pct_with_reviews_among_reported,
# MAGIC     percentile_cont(0.5) WITHIN GROUP (ORDER BY review_count) AS median_review_count,
# MAGIC     ROUND(AVG(review_count), 2) AS mean_review_count,
# MAGIC     percentile_cont(0.5) WITHIN GROUP (ORDER BY rating) AS median_business_rating,
# MAGIC     COUNT_IF(review_count >= 10) AS businesses_with_at_least_10_reviews,
# MAGIC     COUNT_IF(review_count >= 50) AS businesses_with_at_least_50_reviews,
# MAGIC     ROUND(100.0 * COUNT_IF(has_website) / COUNT(*), 2) AS pct_reporting_website,
# MAGIC     ROUND(100.0 * COUNT_IF(has_phone) / COUNT(*), 2) AS pct_reporting_phone,
# MAGIC     ROUND(100.0 * COUNT_IF(has_opening_hours) / COUNT(*), 2) AS pct_reporting_hours
# MAGIC   FROM places_ratings.semantic.v_business_explorer
# MAGIC   GROUP BY run_id, primary_category_key, primary_category_name, zone_key, zone_name
# MAGIC )
# MAGIC SELECT *,
# MAGIC   ROUND(100.0 * businesses_with_reviews /
# MAGIC     NULLIF(SUM(businesses_with_reviews) OVER (PARTITION BY run_id), 0), 2)
# MAGIC     AS pct_of_run_review_pool
# MAGIC FROM segment_metrics;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Summarize memberships from retrieval categories; these counts overlap across categories.
# MAGIC CREATE OR REPLACE VIEW places_ratings.semantic.v_detected_category_metrics AS
# MAGIC SELECT run_id, detected_category_key, detected_category_name,
# MAGIC   COUNT(*) AS business_category_memberships,
# MAGIC   COUNT(DISTINCT struct(business_key, extraction_key)) AS distinct_businesses_detected,
# MAGIC   COUNT_IF(review_count > 0) AS businesses_with_reviews,
# MAGIC   COUNT_IF(review_count = 0) AS businesses_with_zero_reviews,
# MAGIC   COUNT_IF(review_count IS NULL) AS businesses_missing_review_count,
# MAGIC   ROUND(100.0 * COUNT_IF(review_count > 0) / COUNT(*), 2) AS pct_with_reviews,
# MAGIC   ROUND(100.0 * COUNT_IF(review_count > 0) / NULLIF(COUNT(review_count), 0), 2)
# MAGIC     AS pct_with_reviews_among_reported,
# MAGIC   percentile_cont(0.5) WITHIN GROUP (ORDER BY review_count) AS median_review_count,
# MAGIC   ROUND(AVG(review_count), 2) AS mean_review_count,
# MAGIC   COUNT_IF(has_website) AS businesses_reporting_website,
# MAGIC   COUNT_IF(has_phone) AS businesses_reporting_phone
# MAGIC FROM places_ratings.semantic.v_business_category_memberships
# MAGIC GROUP BY run_id, detected_category_key, detected_category_name;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Compare ordinal price groups inside each primary category, retaining coverage denominators.
# MAGIC CREATE OR REPLACE VIEW places_ratings.semantic.v_price_reputation AS
# MAGIC WITH price_metrics AS (
# MAGIC   SELECT run_id, primary_category_key, primary_category_name,
# MAGIC     price_level_key, price_level_name, price_order,
# MAGIC     COUNT(*) AS businesses,
# MAGIC     COUNT(rating) AS businesses_with_rating,
# MAGIC     COUNT(review_count) AS businesses_with_review_count,
# MAGIC     COUNT_IF(review_count > 0) AS businesses_with_reviews,
# MAGIC     COUNT_IF(review_count = 0) AS businesses_with_zero_reviews,
# MAGIC     COUNT_IF(review_count IS NULL) AS businesses_missing_review_count,
# MAGIC     ROUND(100.0 * COUNT(review_count) / COUNT(*), 2) AS pct_reporting_review_count,
# MAGIC     ROUND(100.0 * COUNT_IF(review_count > 0) / COUNT(*), 2) AS pct_with_reviews,
# MAGIC     ROUND(AVG(rating), 2) AS mean_business_rating,
# MAGIC     percentile_cont(0.5) WITHIN GROUP (ORDER BY rating) AS median_business_rating,
# MAGIC     percentile_cont(0.5) WITHIN GROUP (ORDER BY review_count) AS median_review_count,
# MAGIC     ROUND(AVG(review_count), 2) AS mean_review_count
# MAGIC   FROM places_ratings.semantic.v_business_explorer
# MAGIC   GROUP BY run_id, primary_category_key, primary_category_name,
# MAGIC     price_level_key, price_level_name, price_order
# MAGIC )
# MAGIC SELECT *,
# MAGIC   ROUND(100.0 * businesses /
# MAGIC     NULLIF(SUM(businesses) OVER (PARTITION BY run_id, primary_category_key), 0), 2)
# MAGIC     AS pct_of_category_businesses
# MAGIC FROM price_metrics;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate the semantic views and review analytical summaries
# MAGIC These checks validate the semantic views across all runs. A NULL result from `assert_true` is success.
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT assert_true(COUNT(*) > 0, 'No business snapshots are available in the semantic view.')
# MAGIC   AS semantic_data_check
# MAGIC FROM places_ratings.semantic.v_business_explorer;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Inspect classification and zone coverage without excluding unresolved businesses.
# MAGIC SELECT run_id, primary_category_name, zone_name, COUNT(*) AS businesses
# MAGIC FROM places_ratings.semantic.v_business_explorer
# MAGIC GROUP BY run_id, primary_category_name, zone_name
# MAGIC ORDER BY run_id, primary_category_name, businesses DESC;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Compare review presence, volume and observed pool size by primary category.
# MAGIC SELECT run_id, primary_category_name, businesses,
# MAGIC   businesses_with_reviews, businesses_with_zero_reviews,
# MAGIC   businesses_missing_review_count, pct_with_reviews,
# MAGIC   pct_missing_review_count, pct_with_reviews_among_reported,
# MAGIC   median_review_count, mean_review_count,
# MAGIC   pct_of_run_businesses_with_reviews,
# MAGIC   businesses_with_at_least_10_reviews, businesses_with_at_least_50_reviews
# MAGIC FROM places_ratings.semantic.v_category_metrics
# MAGIC ORDER BY run_id, pct_with_reviews DESC, businesses_with_reviews DESC;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Inspect highly rated businesses with an illustrative minimum of 30 reported reviews.
# MAGIC SELECT run_id, business_name, primary_category_name, rating, review_count,
# MAGIC   price_level_name, zone_name
# MAGIC FROM places_ratings.semantic.v_business_explorer
# MAGIC WHERE rating IS NOT NULL AND review_count >= 30
# MAGIC ORDER BY run_id, rating DESC, review_count DESC, place_id LIMIT 20;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Find businesses detected in both cafe and restaurant searches.
# MAGIC SELECT run_id, place_id, business_name, primary_category_name, MAX(review_count) AS review_count
# MAGIC FROM places_ratings.semantic.v_business_category_memberships
# MAGIC WHERE detected_category_key IN ('cafes', 'restaurants')
# MAGIC GROUP BY run_id, business_key, extraction_key, place_id, business_name, primary_category_name
# MAGIC HAVING COUNT(DISTINCT detected_category_key) = 2
# MAGIC ORDER BY run_id, review_count DESC NULLS LAST;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Compare review coverage and volume by assigned zone and primary category.
# MAGIC SELECT run_id, zone_name, primary_category_name,
# MAGIC   COUNT(*) AS businesses,
# MAGIC   COUNT_IF(review_count > 0) AS businesses_with_reviews,
# MAGIC   COUNT_IF(review_count IS NULL) AS businesses_missing_review_count,
# MAGIC   ROUND(100.0 * COUNT_IF(review_count > 0) / COUNT(*), 2) AS pct_with_reviews,
# MAGIC   percentile_cont(0.5) WITHIN GROUP (ORDER BY review_count) AS median_review_count,
# MAGIC   COUNT_IF(review_count >= 50) AS businesses_with_at_least_50_reviews
# MAGIC FROM places_ratings.semantic.v_business_explorer
# MAGIC GROUP BY run_id, zone_name, primary_category_name
# MAGIC ORDER BY run_id, zone_name, pct_with_reviews DESC, businesses DESC;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Compare ordinal price groups inside each primary category, retaining coverage denominators.
# MAGIC SELECT run_id, primary_category_name, price_level_name, businesses,
# MAGIC   businesses_with_rating, businesses_with_review_count,
# MAGIC   median_business_rating, mean_business_rating, median_review_count
# MAGIC FROM places_ratings.semantic.v_price_reputation
# MAGIC ORDER BY run_id, primary_category_name, price_order ASC NULLS LAST, price_level_name;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Compare business ratings across review-count bands within each category.
# MAGIC WITH business_bands AS (
# MAGIC   SELECT business.run_id, business.primary_category_name, business.review_count, business.rating,
# MAGIC     CASE
# MAGIC       WHEN business.review_count IS NULL THEN 6
# MAGIC       WHEN business.review_count = 0 THEN 0
# MAGIC       WHEN business.review_count <= 10 THEN 1
# MAGIC       WHEN business.review_count <= 50 THEN 2
# MAGIC       WHEN business.review_count <= 200 THEN 3
# MAGIC       WHEN business.review_count <= 1000 THEN 4
# MAGIC       ELSE 5
# MAGIC     END AS band_order,
# MAGIC     CASE
# MAGIC       WHEN business.review_count IS NULL THEN 'No reportado'
# MAGIC       WHEN business.review_count = 0 THEN '0'
# MAGIC       WHEN business.review_count <= 10 THEN '1–10'
# MAGIC       WHEN business.review_count <= 50 THEN '11–50'
# MAGIC       WHEN business.review_count <= 200 THEN '51–200'
# MAGIC       WHEN business.review_count <= 1000 THEN '201–1000'
# MAGIC       ELSE 'Más de 1000'
# MAGIC     END AS review_count_band
# MAGIC   FROM places_ratings.semantic.v_business_explorer AS business
# MAGIC )
# MAGIC SELECT run_id, primary_category_name, review_count_band,
# MAGIC   COUNT(*) AS businesses,
# MAGIC   COUNT(rating) AS businesses_with_rating,
# MAGIC   ROUND(percentile_cont(0.5) WITHIN GROUP (ORDER BY rating), 2) AS median_business_rating,
# MAGIC   ROUND(AVG(rating), 2) AS mean_business_rating
# MAGIC FROM business_bands
# MAGIC GROUP BY run_id, primary_category_name, band_order, review_count_band
# MAGIC ORDER BY run_id, primary_category_name, band_order;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Execution notes
# MAGIC Run this notebook after Gold completes. Re-running it replaces semantic views; it does not reload
# MAGIC source data or alter Gold table rows. Analytical reports include `run_id` so each
# MAGIC extraction remains distinguishable.
# MAGIC
# MAGIC
# MAGIC
