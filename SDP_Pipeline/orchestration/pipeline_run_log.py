# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Pipeline Run Log
# MAGIC %md
# MAGIC ## Pipeline Run Log
# MAGIC Runs **after** the pipeline completes to capture per-table execution metrics.
# MAGIC Writes to `ixo_crucible_dev.crucible.pipeline_run_log` as a regular Delta table.
# MAGIC
# MAGIC This notebook is designed to be scheduled as a downstream task in a job:
# MAGIC 1. Task 1: Run the crucible pipeline
# MAGIC 2. Task 2: Run this notebook (captures the latest run's data)

# COMMAND ----------

# DBTITLE 1,Configuration
import os
from databricks.sdk import WorkspaceClient

dbutils.widgets.text("pipeline_name", "")  # Override pipeline name (used by DABs deployment)
dbutils.widgets.text("schema", "audit")  # Target schema for pipeline_run_log table

# Derive pipeline name from this notebook's parent folder, or use override
_override_name = dbutils.widgets.get("pipeline_name").strip()
if _override_name:
    _pipeline_name = _override_name
else:
    _notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    _pipeline_name = os.path.basename(os.path.dirname(os.path.dirname(_notebook_path)))

# Find the pipeline by name, then fetch full details
w = WorkspaceClient()
_matches = [p for p in w.pipelines.list_pipelines(filter=f"name LIKE '{_pipeline_name}'")]
if not _matches:
    raise ValueError(f"No pipeline found with name: {_pipeline_name}")

_details = w.pipelines.get(pipeline_id=_matches[0].pipeline_id)

PIPELINE_ID = _details.pipeline_id
# Prefer configuration parameters over spec-level defaults
_conf = _details.spec.configuration or {}
CATALOG = _conf.get("catalog", _details.spec.catalog)
SCHEMA = dbutils.widgets.get("schema").strip()
TARGET_TABLE = f"{CATALOG}.{SCHEMA}.pipeline_run_log"

print(f"Pipeline: {_details.name} ({PIPELINE_ID})")
print(f"Target:   {TARGET_TABLE}")

# COMMAND ----------

# DBTITLE 1,Build execution log from event_log
from pyspark.sql import functions as F
from pyspark.sql.window import Window

events = spark.sql(f"SELECT * FROM event_log('{PIPELINE_ID}')")

# ---- Load type per update (full_refresh vs incremental) ----
# Exclude dry runs (validate_only = true)
update_info = (
    events
    .filter(F.col("event_type") == "create_update")
    .filter(
        F.coalesce(
            F.get_json_object(F.col("details"), "$.create_update.validate_only"),
            F.lit("false"),
        ) != "true"
    )
    .select(
        F.col("origin.update_id").alias("update_id"),
        F.col("timestamp").alias("update_start_time"),
        F.when(
            F.get_json_object(F.col("details"), "$.create_update.full_refresh") == "true",
            F.lit("FULL_REFRESH"),
        ).otherwise(F.lit("INCREMENTAL")).alias("load_type"),
    )
)

# ---- Flow type from flow_definition events ----
flow_types = (
    events
    .filter(F.col("event_type") == "flow_definition")
    .select(
        F.col("origin.update_id").alias("update_id"),
        F.col("origin.flow_name").alias("table_name"),
        F.regexp_extract(F.col("message"), r"defined as (\w+)", 1).alias("flow_type"),
    )
    .filter(F.col("flow_type") != "VIEW")
)

# ---- Flow start times ----
flow_starts = (
    events
    .filter(F.col("event_type") == "flow_progress")
    .groupBy(
        F.col("origin.update_id").alias("update_id"),
        F.col("origin.flow_name").alias("table_name"),
    )
    .agg(F.min("timestamp").alias("start_time"))
)

# ---- Streaming metrics from last RUNNING event ----
_running_w = Window.partitionBy("update_id", "table_name").orderBy(F.desc("ts"))
running_metrics = (
    events
    .filter(F.col("event_type") == "flow_progress")
    .withColumn("flow_status", F.get_json_object(F.col("details"), "$.flow_progress.status"))
    .filter(F.col("flow_status") == "RUNNING")
    .filter(F.get_json_object(F.col("details"), "$.flow_progress.metrics") != "{}")
    .select(
        F.col("origin.update_id").alias("update_id"),
        F.col("origin.flow_name").alias("table_name"),
        F.col("timestamp").alias("ts"),
        F.col("details"),
    )
    .withColumn("rn", F.row_number().over(_running_w))
    .filter(F.col("rn") == 1)
    .select(
        "update_id", "table_name",
        F.get_json_object(F.col("details"), "$.flow_progress.metrics.num_output_rows").cast("long").alias("streaming_rows_written"),
        F.get_json_object(F.col("details"), "$.flow_progress.metrics.num_upserted_rows").cast("long").alias("streaming_rows_upserted"),
        F.get_json_object(F.col("details"), "$.flow_progress.metrics.num_deleted_rows").cast("long").alias("streaming_rows_deleted"),
    )
)

# ---- Terminal events (first COMPLETED/FAILED per flow per update) ----
_terminal_w = Window.partitionBy("update_id", "table_name").orderBy(F.asc("ts"))
flow_terminal = (
    events
    .filter(F.col("event_type") == "flow_progress")
    .withColumn("flow_status", F.get_json_object(F.col("details"), "$.flow_progress.status"))
    .filter(F.col("flow_status").isin("COMPLETED", "FAILED"))
    .select(
        F.col("origin.update_id").alias("update_id"),
        F.col("origin.flow_name").alias("table_name"),
        F.col("origin.pipeline_name").alias("pipeline_name"),
        F.col("timestamp").alias("ts"),
        F.col("flow_status").alias("status"),
        F.col("details"), F.col("message"), F.col("error"),
    )
    .withColumn("rn", F.row_number().over(_terminal_w))
    .filter(F.col("rn") == 1)
    .select(
        "update_id", "table_name", "pipeline_name",
        F.col("ts").alias("end_time"), "status",
        F.get_json_object(F.col("details"), "$.flow_progress.metrics.num_output_rows").cast("long").alias("mv_rows_written"),
        F.get_json_object(F.col("details"), "$.flow_progress.data_quality.dropped_records").cast("long").alias("rows_dropped_quality"),
        F.when(
            F.col("status") == "FAILED",
            F.coalesce(F.element_at(F.col("error.exceptions"), 1)["message"], F.col("message")),
        ).alias("error_message"),
    )
)

# ---- Join and enrich ----
log = (
    flow_terminal
    .join(flow_starts, on=["update_id", "table_name"], how="left")
    .join(update_info, on="update_id", how="inner")
    .join(flow_types, on=["update_id", "table_name"], how="inner")
    .join(running_metrics, on=["update_id", "table_name"], how="left")
    .withColumn("rows_written", F.coalesce("mv_rows_written", "streaming_rows_written", F.lit(0)))
    .withColumn("rows_upserted", F.coalesce("streaming_rows_upserted", F.lit(0)))
    .withColumn("rows_deleted", F.coalesce("streaming_rows_deleted", F.lit(0)))
    .withColumn("duration_seconds", (F.unix_timestamp("end_time") - F.unix_timestamp("start_time")).cast("long"))
    .withColumn("layer",
        F.when(F.lower("table_name").contains("bronze_"), F.lit("bronze"))
        .when(F.lower("table_name").contains("silver_"), F.lit("silver"))
        .when(F.lower("table_name").contains("gold_"), F.lit("gold"))
        .otherwise(F.lit("other"))
    )
    .withColumn("dataset_type",
        F.when(F.col("flow_type") == "MATERIALIZED_VIEW", F.lit("materialized_view"))
        .otherwise(F.lit("streaming_table"))
    )
    .filter(~F.col("table_name").contains(".__"))
    .filter(~F.col("table_name").contains("pipeline_execution_log"))
    .filter(~F.col("table_name").contains("pipeline_run_log"))
    .select(
        "update_id", "pipeline_name", "table_name", "layer", "dataset_type",
        "flow_type", "load_type", "status", "rows_written", "rows_upserted",
        "rows_deleted",
        F.coalesce("rows_dropped_quality", F.lit(0)).alias("rows_dropped_quality"),
        "error_message", "start_time", "end_time", "duration_seconds", "update_start_time",
    )
)

print(f"Total log entries: {log.count()}")
log.orderBy(F.desc("update_start_time"), "layer", "table_name").display()

# COMMAND ----------

# DBTITLE 1,Write to Delta table (append new runs only)
# Only append runs that aren't already in the table
try:
    existing = spark.read.table(TARGET_TABLE).select("update_id").distinct()
    new_log = log.join(existing, on="update_id", how="left_anti")
    new_count = new_log.count()
    if new_count > 0:
        new_log.write.mode("append").saveAsTable(TARGET_TABLE)
        print(f"\u2705 Appended {new_count} new log entries to {TARGET_TABLE}")
    else:
        print(f"\u2139\ufe0f No new runs to log. Table {TARGET_TABLE} is up to date.")
except Exception:
    # Table doesn't exist yet — create it
    log.write.mode("overwrite").saveAsTable(TARGET_TABLE)
    print(f"\u2705 Created {TARGET_TABLE} with {log.count()} log entries")

# COMMAND ----------

# DBTITLE 1,Show latest run summary
latest = (
    spark.read.table(TARGET_TABLE)
    .orderBy(F.desc("update_start_time"))
    .limit(1)
    .select("update_id")
    .collect()[0][0]
)

print(f"Latest run: {latest}")
(
    spark.read.table(TARGET_TABLE)
    .filter(F.col("update_id") == latest)
    .select("table_name", "layer", "flow_type", "load_type", "status",
            "rows_written", "rows_upserted", "duration_seconds")
    .orderBy("layer", "table_name")
    .display()
)

# COMMAND ----------

