# Databricks notebook source
# DBTITLE 1,Run pipeline (no retries)
"""Run the crucible pipeline without automatic retries.

Replaces the native pipeline task in the job to avoid the platform's
built-in retry loop on failure. Triggers a single pipeline update,
waits for completion, and exits with a clear success/failure status.
"""

import os
import sys
import time
from databricks.sdk import WorkspaceClient

# ---------------------------------------------------------------------------
# Resolve pipeline
# ---------------------------------------------------------------------------
w = WorkspaceClient()

# Job parameters: control refresh behavior from ADF or job run
dbutils.widgets.text("full_refresh", "false")
dbutils.widgets.text("full_refresh_tables", "")  # Comma-separated table names for selective full refresh
dbutils.widgets.text("pipeline_name", "")  # Override pipeline name (used by DABs deployment)

_FULL_REFRESH = dbutils.widgets.get("full_refresh").strip().lower() == "true"
_FULL_REFRESH_TABLES = [
    t.strip() for t in dbutils.widgets.get("full_refresh_tables").split(",")
    if t.strip()
]

_override_name = dbutils.widgets.get("pipeline_name").strip()
if _override_name:
    _pipeline_name = _override_name
else:
    _notebook_path = (
        dbutils.notebook.entry_point.getDbutils()
        .notebook().getContext().notebookPath().get()
    )
    _pipeline_name = os.path.basename(
        os.path.dirname(os.path.dirname(_notebook_path))
    )

_matches = [
    p for p in w.pipelines.list_pipelines(filter=f"name LIKE '{_pipeline_name}'")
]
if not _matches:
    raise ValueError(f"No pipeline found with name: {_pipeline_name}")

PIPELINE_ID = _matches[0].pipeline_id
print(f"Pipeline: {_pipeline_name} ({PIPELINE_ID})")

# ---------------------------------------------------------------------------
# Ensure required schemas exist before running the pipeline
# ---------------------------------------------------------------------------
_details = w.pipelines.get(pipeline_id=PIPELINE_ID)
_conf = _details.spec.configuration or {}
_catalog = _conf.get("catalog", _details.spec.catalog)
for _s in ["bronze", "silver", "gold", "audit"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{_catalog}`.`{_s}`")
print(f"Ensured schemas exist: bronze, silver, gold, audit in {_catalog}")

# ---------------------------------------------------------------------------
# Trigger update with "performance_optimized" compute.
# NOTE: The platform still auto-retries once on failure — this is
# unavoidable. The stop() block below cancels it within seconds.
# ---------------------------------------------------------------------------
import requests as _req

_host = spark.conf.get("spark.databricks.workspaceUrl")
_token = (
    dbutils.notebook.entry_point.getDbutils()
    .notebook().getContext().apiToken().get()
)
_resp = _req.post(
    f"https://{_host}/api/2.0/pipelines/{PIPELINE_ID}/updates",
    headers={"Authorization": f"Bearer {_token}"},
    json={
        "cause": "API_CALL",
        "performance_optimized": True,
        **(  # Selective full refresh: only specified tables get full refresh
            {"full_refresh_selection": _FULL_REFRESH_TABLES}
            if _FULL_REFRESH_TABLES
            else {"full_refresh": _FULL_REFRESH}
        ),
    },
    timeout=30,
)
_resp.raise_for_status()
update_id = _resp.json()["update_id"]
if _FULL_REFRESH_TABLES:
    _mode = f"selective full refresh: {_FULL_REFRESH_TABLES}"
elif _FULL_REFRESH:
    _mode = "full refresh (all tables)"
else:
    _mode = "incremental"
print(f"Update started: {update_id} ({_mode}, no retries)")

# ---------------------------------------------------------------------------
# Poll until terminal state
# ---------------------------------------------------------------------------
_TERMINAL = {"COMPLETED", "FAILED", "CANCELED"}

while True:
    status = w.pipelines.get_update(pipeline_id=PIPELINE_ID, update_id=update_id)
    state = status.update.state.value
    if state in _TERMINAL:
        break
    time.sleep(10)

print(f"Update finished: {state}")

# ---------------------------------------------------------------------------
# STOP the pipeline immediately on failure to prevent auto-retry loop
# ---------------------------------------------------------------------------
if state == "FAILED":
    print("Stopping pipeline to prevent automatic retry...")
    try:
        w.pipelines.stop(pipeline_id=PIPELINE_ID)
        # Wait for pipeline to fully stop
        for _ in range(30):
            _p = w.pipelines.get(pipeline_id=PIPELINE_ID)
            if _p.state and _p.state.value == "IDLE":
                break
            time.sleep(2)
        print("Pipeline stopped.")
    except Exception as ex:
        print(f"Warning: Could not stop pipeline: {ex}")

# ---------------------------------------------------------------------------
# Capture error details for downstream tasks (email notification)
# ---------------------------------------------------------------------------
error_message = ""
if state != "COMPLETED":
    # Try 1: Get error from pipeline events API
    try:
        events = list(w.pipelines.list_pipeline_events(
            pipeline_id=PIPELINE_ID,
            filter=f"update_id = '{update_id}'",
            max_results=50,
            order_by=["timestamp desc"],
        ))
        for e in events:
            if e.level and e.level.value == "ERROR":
                if e.error and e.error.exceptions:
                    error_message = e.error.exceptions[0].message or ""
                elif e.message:
                    error_message = e.message
                if error_message:
                    break
    except Exception as ex:
        print(f"Warning: Could not fetch pipeline events via API: {ex}")

    # Try 2: Query event log via Spark SQL
    if not error_message:
        try:
            err_df = spark.sql(f"""
                SELECT
                    COALESCE(
                        details:error.exceptions[0].message,
                        message
                    ) AS msg
                FROM event_log('{PIPELINE_ID}')
                WHERE update_id = '{update_id}'
                  AND level = 'ERROR'
                ORDER BY timestamp DESC
                LIMIT 1
            """)
            _row = err_df.first()
            if _row and _row.msg:
                error_message = _row.msg
        except Exception as ex:
            print(f"Warning: Could not query event_log: {ex}")

    if not error_message:
        error_message = f"Pipeline update {update_id} ended with state: {state}. Check pipeline logs for details."

# Pass details to downstream tasks via task values
try:
    dbutils.jobs.taskValues.set(key="update_id", value=update_id)
    dbutils.jobs.taskValues.set(key="state", value=state)
    dbutils.jobs.taskValues.set(key="error_message", value=error_message)
except Exception:
    pass  # Not running as a job task

if state != "COMPLETED":
    print(f"Error: {error_message}")
    dbutils.notebook.exit(f"FAILED: Pipeline update {update_id} ended with {state}")
    sys.exit(1)

dbutils.notebook.exit("SUCCESS")