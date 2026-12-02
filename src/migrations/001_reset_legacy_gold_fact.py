# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # One-time migration — rebuild the legacy Gold fact
# MAGIC
# MAGIC Run this notebook once if `fact_business_snapshot` was created with the earlier
# MAGIC fact schema. It removes the Gold fact table and its dependent semantic views.
# MAGIC Silver remains the source of truth; Gold rebuilds the fact and the semantic ETL rebuilds its views.
# MAGIC Do not include this notebook in routine orchestration or run it after migration.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Require at least one legacy-only column so this reset cannot target the new model.
# MAGIC SELECT assert_true(
# MAGIC   COUNT_IF(column_name IN (
# MAGIC     'google_maps_links', 'source_attributions', 'containing_places', 'source_types'
# MAGIC   )) > 0,
# MAGIC   'Legacy Gold fact schema not detected. Reset stopped; do not run this migration.'
# MAGIC ) AS legacy_schema_check
# MAGIC FROM places_ratings.information_schema.columns
# MAGIC WHERE table_schema = 'gold'
# MAGIC   AND table_name = 'fact_business_snapshot';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Remove semantic aggregates introduced after the legacy fact model.
# MAGIC DROP VIEW IF EXISTS places_ratings.semantic.v_detected_category_metrics;

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP VIEW IF EXISTS places_ratings.semantic.v_category_zone_metrics;

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP VIEW IF EXISTS places_ratings.semantic.v_run_summary;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Remove the category metrics view; Gold recreates it after fact reload.
# MAGIC DROP VIEW IF EXISTS places_ratings.semantic.v_category_metrics;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Remove the price reputation view; Gold recreates it after fact reload.
# MAGIC DROP VIEW IF EXISTS places_ratings.semantic.v_price_reputation;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Remove the detected-category view; it depends on the business explorer.
# MAGIC DROP VIEW IF EXISTS places_ratings.semantic.v_business_category_memberships;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Remove the opening-period view; Gold recreates it after fact reload.
# MAGIC DROP VIEW IF EXISTS places_ratings.semantic.v_business_opening_hours_period;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Remove the one-row-per-business explorer before dropping its source fact.
# MAGIC DROP VIEW IF EXISTS places_ratings.semantic.v_business_explorer;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Drop only the derived Gold fact; source snapshots remain available in Silver.
# MAGIC DROP TABLE IF EXISTS places_ratings.gold.fact_business_snapshot;
