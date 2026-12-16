# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Pipeline Email Notification
# MAGIC %md
# MAGIC ## Pipeline Email Notification
# MAGIC Sends a formatted HTML email via **Azure Logic App** after each pipeline run:
# MAGIC - Pipeline summary (name, timing, status)
# MAGIC - Error message (if failed)
# MAGIC - Per-table metrics table (rows inserted/updated)
# MAGIC
# MAGIC **Prerequisite:** The `pipeline_run_log` notebook must run first to capture metrics.

# COMMAND ----------

# DBTITLE 1,Configuration
import os
from databricks.sdk import WorkspaceClient

dbutils.widgets.text("pipeline_name", "")  # Override pipeline name (used by DABs deployment)
dbutils.widgets.text("schema", "audit")  # Target schema for pipeline_run_log table

# --- Resolve pipeline settings dynamically ---
_notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
_override_name = dbutils.widgets.get("pipeline_name").strip()
if _override_name:
    _pipeline_name = _override_name
else:
    _pipeline_name = os.path.basename(os.path.dirname(os.path.dirname(_notebook_path)))

w = WorkspaceClient()
_matches = [p for p in w.pipelines.list_pipelines(filter=f"name LIKE '{_pipeline_name}'")]
if not _matches:
    raise ValueError(f"No pipeline found with name: {_pipeline_name}")
_details = w.pipelines.get(pipeline_id=_matches[0].pipeline_id)

_conf = _details.spec.configuration or {}
CATALOG = _conf.get("catalog", _details.spec.catalog)
SCHEMA = dbutils.widgets.get("schema").strip()
LOG_TABLE = f"{CATALOG}.{SCHEMA}.pipeline_run_log"

# Job parameters (passed from ADF or manual job run).
dbutils.widgets.text("logic_app_url", "")
dbutils.widgets.text("email_recipients", "")
dbutils.widgets.text("start_time", "")  # ADF first activity start time (ISO 8601)

LOGIC_APP_URL = dbutils.widgets.get("logic_app_url").strip()
EMAIL_RECIPIENTS = dbutils.widgets.get("email_recipients").strip()
START_TIME_PARAM = dbutils.widgets.get("start_time").strip()

if not LOGIC_APP_URL:
    raise ValueError(
        "Missing job parameter: 'logic_app_url'. "
        "Pass it from ADF or the job task configuration."
    )
if not EMAIL_RECIPIENTS:
    raise ValueError(
        "Missing job parameter: 'email_recipients'. "
        "Pass it from ADF or the job task configuration (comma-separated for multiple)."
    )

# --- Find latest job run for this pipeline ---
PIPELINE_ID = _details.pipeline_id
JOB_RUN = None

# 1) Try job context (when running as a job task)
try:
    ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
    _parent_run_id = ctx.tags().apply("multitaskParentRunId")
    if _parent_run_id:
        JOB_RUN = w.jobs.get_run(run_id=int(_parent_run_id))
except Exception:
    pass

# 2) If not in a job, find the job that runs this pipeline and get its latest run
_RUN_PIPELINE_PATH = os.path.dirname(_notebook_path) + "/run_pipeline"
if JOB_RUN is None:
    try:
        for _j in w.jobs.list():
            _full_job = w.jobs.get(job_id=_j.job_id)
            for _t in (_full_job.settings.tasks or []):
                if (_t.notebook_task
                    and _t.notebook_task.notebook_path
                    and "run_pipeline" in _t.notebook_task.notebook_path):
                    _runs = list(w.jobs.list_runs(job_id=_j.job_id, limit=1))
                    if _runs:
                        JOB_RUN = w.jobs.get_run(run_id=_runs[0].run_id)
                    break
            if JOB_RUN:
                break
    except Exception:
        pass

if JOB_RUN:
    print(f"Job run: {JOB_RUN.run_name} (run_id: {JOB_RUN.run_id})")
else:
    print("No job run found — using event log timing")

print(f"Pipeline: {_details.name}")
print(f"Log table: {LOG_TABLE}")

# COMMAND ----------

# DBTITLE 1,Query latest pipeline run
from pyspark.sql import functions as F
from types import SimpleNamespace

# --- Read task values from run_pipeline (when running as job) ---
TASK_STATE = None
TASK_ERROR = ""
TASK_UPDATE_ID = None
try:
    TASK_STATE = dbutils.jobs.taskValues.get(taskKey="run_pipeline", key="state")
    TASK_ERROR = dbutils.jobs.taskValues.get(taskKey="run_pipeline", key="error_message", default="")
    TASK_UPDATE_ID = dbutils.jobs.taskValues.get(taskKey="run_pipeline", key="update_id", default=None)
except Exception:
    pass  # Not running as a job task

print(f"Task values → state: {TASK_STATE}, update_id: {TASK_UPDATE_ID}")
if TASK_ERROR:
    print(f"Task error: {TASK_ERROR[:200]}")

# --- Query pipeline_run_log for table-level data ---
_log_df = spark.read.table(LOG_TABLE)

table_rows = []
failed_tables = []
summary = None

# If we have the current update_id, check if the log has data for THIS update
# (not a stale previous run)
if TASK_UPDATE_ID:
    _current_df = _log_df.filter(F.col("update_id") == TASK_UPDATE_ID)
    _count = _current_df.count()
    if _count > 0:
        # Log has data for the current update → table-level refresh happened
        run_df = _current_df.orderBy("layer", "table_name")
        table_rows = run_df.select(
            "table_name", "layer", "status", "rows_written", "rows_upserted",
            "rows_deleted", "error_message"
        ).collect()
        summary = run_df.agg(
            F.first("pipeline_name").alias("pipeline_name"),
            F.first("load_type").alias("load_type"),
            F.first("update_start_time").alias("update_start_time"),
            F.min("start_time").alias("start_time"),
            F.max("end_time").alias("end_time"),
        ).collect()[0]
        failed_tables = [r for r in table_rows if r.status == "FAILED"]
    else:
        print(f"No log entries for update {TASK_UPDATE_ID} — pipeline-level failure")
else:
    # No task values (manual run) — use latest update from log
    _row = _log_df.orderBy(F.desc("update_start_time")).select("update_id").first()
    if _row:
        run_df = _log_df.filter(F.col("update_id") == _row[0]).orderBy("layer", "table_name")
        table_rows = run_df.select(
            "table_name", "layer", "status", "rows_written", "rows_upserted",
            "rows_deleted", "error_message"
        ).collect()
        if table_rows:
            summary = run_df.agg(
                F.first("pipeline_name").alias("pipeline_name"),
                F.first("load_type").alias("load_type"),
                F.first("update_start_time").alias("update_start_time"),
                F.min("start_time").alias("start_time"),
                F.max("end_time").alias("end_time"),
            ).collect()[0]
            failed_tables = [r for r in table_rows if r.status == "FAILED"]

# --- Determine status ---
if TASK_STATE == "FAILED":
    pipeline_status = "FAILED"
elif TASK_STATE == "COMPLETED" and not failed_tables:
    pipeline_status = "SUCCESS"
elif failed_tables:
    pipeline_status = "FAILED"
elif TASK_STATE:
    pipeline_status = TASK_STATE
else:
    pipeline_status = "SUCCESS" if table_rows else "UNKNOWN"

# --- Build a summary namespace for pipeline-level failures (no table data) ---
if summary is None:
    summary = SimpleNamespace(
        pipeline_name=_pipeline_name,
        load_type="N/A",
        update_start_time=None,
        start_time=None,
        end_time=None,
    )

print(f"\nPipeline: {summary.pipeline_name}")
print(f"Status: {pipeline_status}")
print(f"Tables refreshed: {len(table_rows)}")

# COMMAND ----------

# DBTITLE 1,Build HTML email
from datetime import timezone

def _fmt_ts(ts):
    """Format timestamp for email."""
    if ts is None:
        return "N/A"
    return ts.strftime("%Y-%m-%d %H:%M:%S UTC")

def _fmt_duration(seconds):
    """Format seconds as human-readable duration."""
    if seconds is None:
        return "N/A"
    m, s = divmod(int(seconds), 60)
    h, m = divmod(m, 60)
    if h > 0:
        return f"{h}h {m}m {s}s"
    if m > 0:
        return f"{m}m {s}s"
    return f"{s}s"

from datetime import datetime, timezone as tz
from dateutil import parser as dtparser

# Timing: start_time from ADF parameter, end_time = now
# Priority: 1) ADF parameter  2) Databricks job start  3) Event log
email_end_time = datetime.now(tz=tz.utc)

if START_TIME_PARAM:
    # ADF passes ISO 8601 (e.g. "2026-09-14T09:00:00.000Z")
    email_start_time = dtparser.isoparse(START_TIME_PARAM)
    if email_start_time.tzinfo is None:
        email_start_time = email_start_time.replace(tzinfo=tz.utc)
    pipeline_duration = (email_end_time - email_start_time).total_seconds()
    print(f"[ADF] start={email_start_time}, end={email_end_time}, duration={pipeline_duration:.0f}s")
elif JOB_RUN and JOB_RUN.start_time:
    # Databricks job run start time (running from Databricks directly)
    email_start_time = datetime.fromtimestamp(JOB_RUN.start_time / 1000, tz=tz.utc)
    pipeline_duration = (email_end_time - email_start_time).total_seconds()
    print(f"[Job] start={email_start_time}, end={email_end_time}, duration={pipeline_duration:.0f}s")
else:
    # Fallback: use event log timing (manual notebook run outside job)
    email_start_time = summary.update_start_time or summary.start_time
    pipeline_duration = None
    if email_start_time:
        pipeline_duration = (email_end_time - email_start_time).total_seconds()
    print(f"[Fallback] start={email_start_time}, end={email_end_time}")

# Status color
status_color = "#28a745" if pipeline_status == "SUCCESS" else "#dc3545"

# Build error section
error_html = ""
if pipeline_status == "FAILED":
    error_html = """
    <div style="background-color: #fff3f3; border-left: 4px solid #dc3545; padding: 12px; margin: 16px 0;">
        <strong style="color: #dc3545;">Error Details:</strong><br/>
    """
    if not table_rows and TASK_ERROR:
        # Pipeline-level failure (before any table refresh)
        _msg = TASK_ERROR[:500] + "..." if len(TASK_ERROR) > 500 else TASK_ERROR
        error_html += f'<br/><strong>Pipeline Error:</strong><br/><pre style="white-space:pre-wrap;font-size:12px;color:#333;">{_msg}</pre>'
    elif not table_rows:
        error_html += '<br/><pre style="white-space:pre-wrap;font-size:12px;color:#333;">Pipeline failed before any tables were refreshed. Check the pipeline logs for details.</pre>'
    else:
        # Table-level failures
        for row in failed_tables:
            tbl = row.table_name.split(".")[-1] if row.table_name else "Unknown"
            msg = row.error_message or "No details available"
            if len(msg) > 500:
                msg = msg[:500] + "..."
            error_html += f'<br/><strong>{tbl}:</strong><br/><pre style="white-space:pre-wrap;font-size:12px;color:#333;">{msg}</pre>'
    error_html += "</div>"

# Build per-table metrics table
table_html = """
<table style="border-collapse: collapse; width: 100%; font-size: 14px; margin-top: 16px;">
    <thead>
        <tr style="background-color: #f8f9fa; border-bottom: 2px solid #dee2e6;">
            <th style="padding: 10px; text-align: left; border: 1px solid #dee2e6;">Sr.No</th>
            <th style="padding: 10px; text-align: left; border: 1px solid #dee2e6;">Table Name</th>
            <th style="padding: 10px; text-align: left; border: 1px solid #dee2e6;">Layer</th>
            <th style="padding: 10px; text-align: left; border: 1px solid #dee2e6;">Status</th>
            <th style="padding: 10px; text-align: right; border: 1px solid #dee2e6;">Rows Inserted/Updated</th>
        </tr>
    </thead>
    <tbody>
"""

for i, row in enumerate(table_rows, 1):
    short_name = row.table_name.split(".")[-1] if row.table_name else "Unknown"
    rows_count = (row.rows_written or 0) + (row.rows_upserted or 0)
    row_status = row.status or "UNKNOWN"
    row_color = "#28a745" if row_status == "COMPLETED" else "#dc3545"
    bg = "#ffffff" if i % 2 == 1 else "#f8f9fa"

    table_html += f"""
        <tr style="background-color: {bg};">
            <td style="padding: 8px; border: 1px solid #dee2e6;">{i}</td>
            <td style="padding: 8px; border: 1px solid #dee2e6;"><strong>{short_name}</strong></td>
            <td style="padding: 8px; border: 1px solid #dee2e6;">{row.layer.upper()}</td>
            <td style="padding: 8px; border: 1px solid #dee2e6; color: {row_color};">{row_status}</td>
            <td style="padding: 8px; border: 1px solid #dee2e6; text-align: right;">{rows_count:,}</td>
        </tr>
    """

table_html += "</tbody></table>"

# Full email HTML
_load_type = getattr(summary, 'load_type', 'N/A') or 'N/A'
email_subject = f"Pipeline '{summary.pipeline_name}' — {pipeline_status} [{_load_type}]"

email_body = f"""
<html>
<body style="font-family: Segoe UI, Arial, sans-serif; color: #333; max-width: 800px; margin: 0 auto;">
    <div style="background-color: #1b3a5c; padding: 20px; border-radius: 8px 8px 0 0;">
        <h2 style="color: #ffffff; margin: 0;">🔔 Pipeline Execution Report</h2>
    </div>

    <div style="padding: 20px; border: 1px solid #dee2e6; border-top: none; border-radius: 0 0 8px 8px;">

        <table style="font-size: 14px; margin-bottom: 16px;">
            <tr><td style="padding: 4px 16px 4px 0;"><strong>Pipeline Name:</strong></td>
                <td>{summary.pipeline_name}</td></tr>
            <tr><td style="padding: 4px 16px 4px 0;"><strong>Start Time:</strong></td>
                <td>{_fmt_ts(email_start_time)}</td></tr>
            <tr><td style="padding: 4px 16px 4px 0;"><strong>End Time:</strong></td>
                <td>{_fmt_ts(email_end_time)}</td></tr>
            <tr><td style="padding: 4px 16px 4px 0;"><strong>Duration:</strong></td>
                <td>{_fmt_duration(pipeline_duration)}</td></tr>
            <tr><td style="padding: 4px 16px 4px 0;"><strong>Load Type:</strong></td>
                <td>{summary.load_type}</td></tr>
            <tr><td style="padding: 4px 16px 4px 0;"><strong>Status:</strong></td>
                <td><span style="color: {status_color}; font-weight: bold;">{pipeline_status}</span></td></tr>
        </table>

        {error_html}

        {f'<h3 style="margin-top: 24px; border-bottom: 1px solid #dee2e6; padding-bottom: 8px;">Table-Level Summary</h3>' + table_html if table_rows else ''}

        <p style="font-size: 12px; color: #888; margin-top: 24px;">This is an automated notification from the Crucible pipeline.</p>
    </div>
</body>
</html>
"""

# Preview in notebook
displayHTML(email_body)

# COMMAND ----------

# DBTITLE 1,Send email via Azure Logic App
import requests

payload = {
    "to": EMAIL_RECIPIENTS,
    "subject": email_subject,
    "html": email_body,
}

response = requests.post(
    LOGIC_APP_URL,
    json=payload,
    timeout=30,
)

if response.status_code in (200, 202):
    print(f"✅ Email triggered via Azure Logic App (status: {response.status_code})")
else:
    print(f"❌ Logic App returned {response.status_code}: {response.text}")

# COMMAND ----------

