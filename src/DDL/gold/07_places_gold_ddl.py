# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# COMMAND ----------
# MAGIC %md
# MAGIC # Gold table definitions
# MAGIC This DDL is standalone and creates managed Delta tables with explicit schemas.
# MAGIC It does not depend on temporary source views from the Gold ETL notebook.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create the managed Gold schema.
# MAGIC CREATE SCHEMA IF NOT EXISTS places_ratings.gold
# MAGIC COMMENT 'Dimensional and analytical model for business snapshots';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create dim_category without replacing existing dimension data.
# MAGIC CREATE TABLE IF NOT EXISTS places_ratings.gold.dim_category (
# MAGIC     category_key STRING,
# MAGIC     category_name STRING,
# MAGIC     display_order INT
# MAGIC ) USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create dim_zone without replacing existing dimension data.
# MAGIC CREATE TABLE IF NOT EXISTS places_ratings.gold.dim_zone (
# MAGIC     zone_key STRING,
# MAGIC     zone_name STRING,
# MAGIC     city_name STRING
# MAGIC ) USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create dim_price_level without replacing existing dimension data.
# MAGIC CREATE TABLE IF NOT EXISTS places_ratings.gold.dim_price_level (
# MAGIC     price_level_key STRING,
# MAGIC     source_price_level STRING,
# MAGIC     price_level_name STRING,
# MAGIC     price_order INT
# MAGIC ) USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create dim_date without replacing existing dimension data.
# MAGIC CREATE TABLE IF NOT EXISTS places_ratings.gold.dim_date (
# MAGIC     date_key INT,
# MAGIC     calendar_date DATE,
# MAGIC     calendar_year INT,
# MAGIC     calendar_quarter INT,
# MAGIC     calendar_month INT,
# MAGIC     day_of_month INT,
# MAGIC     iso_day_of_week INT,
# MAGIC     is_weekend BOOLEAN
# MAGIC ) USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create dim_extraction without replacing existing dimension data.
# MAGIC CREATE TABLE IF NOT EXISTS places_ratings.gold.dim_extraction (
# MAGIC     extraction_key STRING,
# MAGIC     run_id STRING,
# MAGIC     started_at_utc TIMESTAMP,
# MAGIC     finished_at_utc TIMESTAMP,
# MAGIC     mapping_versions ARRAY<STRING>,
# MAGIC     field_set_versions ARRAY<STRING>,
# MAGIC     source_business_count BIGINT,
# MAGIC     source_observation_count BIGINT
# MAGIC ) USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create dim_business without replacing existing dimension data.
# MAGIC CREATE TABLE IF NOT EXISTS places_ratings.gold.dim_business (
# MAGIC     business_key STRING,
# MAGIC     place_id STRING,
# MAGIC     business_name STRING,
# MAGIC     name_language STRING,
# MAGIC     primary_type STRING,
# MAGIC     formatted_address STRING,
# MAGIC     latitude DOUBLE,
# MAGIC     longitude DOUBLE,
# MAGIC     attributes_observed_at_utc TIMESTAMP,
# MAGIC     attributes_run_id STRING
# MAGIC ) USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create fact_business_snapshot without replacing existing fact rows.
# MAGIC CREATE TABLE IF NOT EXISTS places_ratings.gold.fact_business_snapshot (
# MAGIC     business_key STRING,
# MAGIC     extraction_key STRING,
# MAGIC     date_key INT,
# MAGIC     primary_category_key STRING,
# MAGIC     price_level_key STRING,
# MAGIC     zone_key STRING,
# MAGIC     rating DOUBLE,
# MAGIC     review_count BIGINT,
# MAGIC     business_status STRING,
# MAGIC     website_uri STRING,
# MAGIC     national_phone_number STRING,
# MAGIC     regular_opening_hours STRUCT<
# MAGIC         periods: ARRAY<STRUCT<
# MAGIC             open: STRUCT<
# MAGIC                 day: INT, hour: INT, minute: INT,
# MAGIC                 date: STRUCT<year: INT, month: INT, day: INT>,
# MAGIC                 truncated: BOOLEAN
# MAGIC             >,
# MAGIC             close: STRUCT<
# MAGIC                 day: INT, hour: INT, minute: INT,
# MAGIC                 date: STRUCT<year: INT, month: INT, day: INT>,
# MAGIC                 truncated: BOOLEAN
# MAGIC             >
# MAGIC         >>,
# MAGIC         weekdayDescriptions: ARRAY<STRING>,
# MAGIC         secondaryHoursType: STRING,
# MAGIC         specialDays: ARRAY<STRUCT<date: STRUCT<year: INT, month: INT, day: INT>>>,
# MAGIC         nextOpenTime: STRING,
# MAGIC         nextCloseTime: STRING,
# MAGIC         openNow: BOOLEAN
# MAGIC     >,
# MAGIC     weekday_descriptions ARRAY<STRING>,
# MAGIC     google_maps_uri STRING,
# MAGIC     google_maps_links STRUCT<
# MAGIC         directionsUri: STRING,
# MAGIC         placeUri: STRING,
# MAGIC         writeAReviewUri: STRING,
# MAGIC         reviewsUri: STRING,
# MAGIC         photosUri: STRING
# MAGIC     >,
# MAGIC     write_review_uri STRING,
# MAGIC     reviews_uri STRING,
# MAGIC     source_attributions ARRAY<STRUCT<provider: STRING, providerUri: STRING>>,
# MAGIC     containing_places ARRAY<STRUCT<name: STRING, id: STRING>>,
# MAGIC     pure_service_area_business BOOLEAN,
# MAGIC     has_website BOOLEAN,
# MAGIC     has_phone BOOLEAN,
# MAGIC     has_opening_hours BOOLEAN,
# MAGIC     has_rating BOOLEAN,
# MAGIC     has_review_count BOOLEAN,
# MAGIC     has_price_level BOOLEAN,
# MAGIC     has_write_review_link BOOLEAN,
# MAGIC     source_types ARRAY<STRING>,
# MAGIC     source_observation_count BIGINT,
# MAGIC     first_observed_at_utc TIMESTAMP,
# MAGIC     last_observed_at_utc TIMESTAMP,
# MAGIC     selected_observation_id STRING,
# MAGIC     selected_extracted_at_utc TIMESTAMP,
# MAGIC     selected_source_file_path STRING,
# MAGIC     silver_snapshot_hash STRING,
# MAGIC     classification_rule_version STRING,
# MAGIC     zone_rule_version STRING,
# MAGIC     fact_content_hash STRING,
# MAGIC     gold_ingested_at TIMESTAMP
# MAGIC ) USING DELTA
# MAGIC COMMENT 'One analytical business snapshot per business and extraction';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create bridge_business_category without replacing existing bridge rows.
# MAGIC CREATE TABLE IF NOT EXISTS places_ratings.gold.bridge_business_category (
# MAGIC     business_key STRING,
# MAGIC     extraction_key STRING,
# MAGIC     category_key STRING
# MAGIC ) USING DELTA
# MAGIC COMMENT 'Retrieval-category memberships for each business snapshot';
