# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# COMMAND ----------
# MAGIC %md
# MAGIC # Silver business snapshot table
# MAGIC This DDL is standalone. It creates the Silver schema and table with an explicit schema;
# MAGIC it does not depend on a temporary source view from the Silver load notebook.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create the consolidated Silver table without replacing existing snapshots.
# MAGIC CREATE SCHEMA IF NOT EXISTS places_ratings.silver
# MAGIC COMMENT 'Structured and validated business observations';
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS places_ratings.silver.business_snapshots (
# MAGIC     run_id STRING,
# MAGIC     place_id STRING,
# MAGIC     business_name STRING,
# MAGIC     name_language STRING,
# MAGIC     primary_type STRING,
# MAGIC     source_types ARRAY<STRING>,
# MAGIC     formatted_address STRING,
# MAGIC     latitude DOUBLE,
# MAGIC     longitude DOUBLE,
# MAGIC     business_status STRING,
# MAGIC     rating DOUBLE,
# MAGIC     review_count BIGINT,
# MAGIC     website_uri STRING,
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
# MAGIC     source_attributions ARRAY<STRUCT<provider: STRING, providerUri: STRING>>,
# MAGIC     google_maps_links STRUCT<
# MAGIC         directionsUri: STRING,
# MAGIC         placeUri: STRING,
# MAGIC         writeAReviewUri: STRING,
# MAGIC         reviewsUri: STRING,
# MAGIC         photosUri: STRING
# MAGIC     >,
# MAGIC     write_review_uri STRING,
# MAGIC     reviews_uri STRING,
# MAGIC     national_phone_number STRING,
# MAGIC     containing_places ARRAY<STRUCT<name: STRING, id: STRING>>,
# MAGIC     pure_service_area_business BOOLEAN,
# MAGIC     price_level STRING,
# MAGIC     requested_categories ARRAY<STRING>,
# MAGIC     search_nuclei ARRAY<STRING>,
# MAGIC     search_parent_areas ARRAY<STRING>,
# MAGIC     search_cities ARRAY<STRING>,
# MAGIC     source_observation_count BIGINT,
# MAGIC     first_observed_at_utc TIMESTAMP,
# MAGIC     last_observed_at_utc TIMESTAMP,
# MAGIC     selected_observation_id STRING,
# MAGIC     selected_query_key STRING,
# MAGIC     selected_extraction_id STRING,
# MAGIC     selected_source_file_path STRING,
# MAGIC     selected_extracted_at_utc TIMESTAMP,
# MAGIC     mapping_version STRING,
# MAGIC     field_set_version STRING,
# MAGIC     consolidation_rule_version STRING,
# MAGIC     snapshot_content_hash STRING,
# MAGIC     silver_ingested_at TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC COMMENT 'One consolidated business snapshot per extraction run and Google place ID';
