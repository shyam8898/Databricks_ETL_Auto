"""Silver Layer: Dynamic data cleansing and transformation.

Dynamically creates silver tables by scanning the silver/ directory for definitions.
Supports both SQL (YAML in silver/sql/) and PySpark (Python in silver/pyspark/).

Supports two modes:
  - Streaming (Auto CDC): SCD Type 1, 2, or 4 — deduplication handled
    natively by Auto CDC via sequence_by (no manual dropDuplicates)
  - Materialized View: Batch transformation with deduplication by key columns

SQL (YAML) format — silver/sql/<table_name>.yaml:
  table_name: "my_table"
  type: "streaming"            # or "materialized_view"
  schema: "crucible"           # required: Unity Catalog schema to publish to
  scd_type: 1                  # 1, 2, or 4 (streaming only)
  keys: ["col1", "col2"]       # required for streaming; optional for MV
  cluster_by: "auto"           # optional: "auto" or list of columns
  audit_columns:               # optional: columns to keep in silver but
    - "_rescued_data"           #   exclude from SCD2 history tracking
    - "_metadata"
  query: |                     # SQL transformation
    SELECT ... FROM STREAM source_table WHERE ...

PySpark format — silver/pyspark/<table_name>.py:
  TABLE_NAME = "my_table"
  TYPE = "streaming"           # or "materialized_view"
  SCHEMA = "crucible"          # required: Unity Catalog schema to publish to
  SCD_TYPE = 1                 # 1, 2, or 4 (streaming only)
  KEYS = ["col1", "col2"]      # required for streaming; optional for MV
  CLUSTER_BY = None            # optional: "auto" or ["col1", "col2"]
  AUDIT_COLUMNS = ["_rescued_data", "_metadata"]  # optional (streaming only)
  SEQUENCE_BY = "_ingested_at"  # optional for MV: dedup ordering (DESC)
  def transform(spark):        # PySpark transformation → returns DataFrame
      ...

SCD types:
  1 = Keep latest per key (overwrites)
  2 = Full history with __START_AT / __END_AT
  4 = Current table + <table_name>_history (SCD1 + SCD2)

New silver tables: add a .yaml in silver/sql/ or a .py in silver/pyspark/.
No code changes to this file required. No config.yaml entries needed.
"""

import os
import sys

# Pipeline library files are executed in isolation; add the transformations
# directory to sys.path so the validators package is importable.
sys.path.append(os.path.join(spark.conf.get("root_path"), "transformations"))

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from validators.yaml_validation import load_silver_definitions

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
_CATALOG = spark.conf.get("catalog")

# Derive path to silver/ directory from pipeline root
_ROOT_DIR = spark.conf.get("root_path")
_SILVER_DIR = os.path.join(_ROOT_DIR, "silver")


# ---------------------------------------------------------------------------
# YAML definitions
# ---------------------------------------------------------------------------
# Shared parsing and validation lives in transformations/validators/yaml_validation.py


# ---------------------------------------------------------------------------
# Streaming Table Factory (Auto CDC with SCD)
# ---------------------------------------------------------------------------
def _resolve_cluster_by(cluster_by_value):
    """Resolve cluster_by YAML value into API kwargs.

    Returns a dict to unpack into dp.create_streaming_table() or
    @dp.materialized_view():
      - {"cluster_by_auto": True}  for "auto"
      - {"cluster_by": [...]}      for explicit columns
      - {}                         when not provided
    """
    if cluster_by_value is None:
        return {}
    if isinstance(cluster_by_value, str) and cluster_by_value.lower() == "auto":
        return {"cluster_by_auto": True}
    return {"cluster_by": cluster_by_value}


# Auto Loader metadata columns — always dropped at silver layer.
_AUTO_LOADER_META = ["_rescued_data", "_metadata"]


def _get_dataframe(query, transform_fn):
    """Return a DataFrame from either a SQL query or a PySpark transform function."""
    if transform_fn:
        return transform_fn(spark)
    return spark.sql(query)


def _clean_metadata(df):
    """Drop Auto Loader metadata columns from the DataFrame if present."""
    for col_name in _AUTO_LOADER_META:
        if col_name in df.columns:
            df = df.drop(col_name)
    return df



def _create_streaming_scd_table(table_name, schema, keys, scd_type, sequence_by,
                                audit_columns=None,
                                query=None, transform_fn=None, cluster_by=None):
    """Create a streaming table with Auto CDC for deduplication/SCD."""
    fq_name = f"{_CATALOG}.{schema}.silver_{table_name}"
    staging_view_name = f"__{table_name}_staging"
    scd_label = "SCD" + str(scd_type)

    # Step 1: Temporary view.
    # If audit_columns declared: keep those columns in silver.
    # If not declared: drop Auto Loader metadata if present.
    # No manual dedup needed, Auto CDC handles ordering/duplicates
    # per key via sequence_by natively.
    @dp.temporary_view(name=staging_view_name)
    def _staging_view():
        df = _get_dataframe(query, transform_fn)
        if not audit_columns:
            df = _clean_metadata(df)
        return df

    # Step 2: Create target streaming table
    dp.create_streaming_table(
        name=fq_name,
        comment=f"Silver [{scd_label}]: silver_{table_name}",
        **_resolve_cluster_by(cluster_by),
    )

    # Step 3: Auto CDC flow handles deduplication and SCD tracking
    cdc_kwargs = dict(
        target=fq_name,
        source=staging_view_name,
        keys=keys,
        sequence_by=sequence_by,
        stored_as_scd_type=scd_type,
        ignore_null_updates=True,
    )
    # For SCD2: exclude audit_columns + sequence_by from history
    # tracking so re-ingested identical rows don't create false
    # history entries.  If no audit_columns, only sequence_by.
    if scd_type == 2:
        cdc_kwargs["track_history_except_column_list"] = (
            (audit_columns or []) + [sequence_by]
        )
    dp.create_auto_cdc_flow(**cdc_kwargs)


# ---------------------------------------------------------------------------
# SCD Type 4: Current table + separate history table
# ---------------------------------------------------------------------------
def _create_scd4_tables(table_name, schema, keys, sequence_by, audit_columns=None,
                        query=None, transform_fn=None, cluster_by=None):
    """SCD Type 4: Current records + historical (superseded) records only.

    Creates three datasets from the same staging view:
      - silver_<table_name>              : SCD1 (latest per key, published)
      - __<table_name>_scd2_tracking     : SCD2 (all versions, private/internal)
      - silver_<table_name>_history      : MV (only superseded records, published)
    """
    fq_name = f"{_CATALOG}.{schema}.silver_{table_name}"
    history_name = f"{_CATALOG}.{schema}.silver_{table_name}_history"
    tracking_name = f"__{table_name}_scd2_tracking"
    staging_view_name = f"__{table_name}_staging"

    @dp.temporary_view(name=staging_view_name)
    def _staging_view():
        df = _get_dataframe(query, transform_fn)
        if not audit_columns:
            df = _clean_metadata(df)
        return df

    # Current table: SCD Type 1 (latest per key)
    dp.create_streaming_table(
        name=fq_name,
        comment=f"Silver [SCD4-current]: silver_{table_name}",
        **_resolve_cluster_by(cluster_by),
    )
    dp.create_auto_cdc_flow(
        target=fq_name,
        source=staging_view_name,
        keys=keys,
        sequence_by=sequence_by,
        stored_as_scd_type=1,
        ignore_null_updates=True,
    )

    # Internal SCD2 tracking table (private — not published to catalog)
    dp.create_streaming_table(
        name=tracking_name,
        comment=f"Silver [SCD4-tracking]: {tracking_name} (internal)",
        private=True,
    )
    dp.create_auto_cdc_flow(
        target=tracking_name,
        source=staging_view_name,
        keys=keys,
        sequence_by=sequence_by,
        stored_as_scd_type=2,
        ignore_null_updates=True,
        track_history_except_column_list=(audit_columns or []) + [sequence_by],
    )

    # History view: only superseded records (where __END_AT IS NOT NULL)
    @dp.materialized_view(
        name=history_name,
        comment=f"Silver [SCD4-history]: silver_{table_name}_history",
        **_resolve_cluster_by(cluster_by),
    )
    def _history_mv():
        return (
            spark.read.table(tracking_name)
            .filter("__END_AT IS NOT NULL")
        )


# ---------------------------------------------------------------------------
# Materialized View Factory (Batch with Dedup)
# ---------------------------------------------------------------------------
def _dedup_batch_dataframe(df, keys, sequence_by=None):
    """Drop duplicates in a batch DataFrame by key columns.

    Keeps the latest record per key:
      - If sequence_by is provided: ORDER BY sequence_by DESC
      - Else if _ingested_at is present: ORDER BY _ingested_at DESC
      - Otherwise: simple dropDuplicates on keys.

    Only called when keys are provided. If no keys, no dedup is applied.
    """
    order_col = sequence_by or ("_ingested_at" if "_ingested_at" in df.columns else None)
    if order_col:
        w = Window.partitionBy(*keys).orderBy(F.desc(order_col))
        return (
            df
            .withColumn("_dedup_rn", F.row_number().over(w))
            .filter("_dedup_rn = 1")
            .drop("_dedup_rn")
        )
    return df.dropDuplicates(keys)


def _create_materialized_view(table_name, schema, keys=None, sequence_by=None,
                               query=None, transform_fn=None, cluster_by=None):
    """Create a materialized view with optional deduplication by key columns.

    When keys are provided, deduplicates using _dedup_batch_dataframe.
    sequence_by controls the ordering (DESC — latest record wins).
    When keys are not provided, no deduplication is applied.
    """
    fq_name = f"{_CATALOG}.{schema}.silver_{table_name}_mv"

    @dp.materialized_view(
        name=fq_name,
        comment=f"Silver [MV]: silver_{table_name}_mv",
        **_resolve_cluster_by(cluster_by),
    )
    def _mv():
        df = _get_dataframe(query, transform_fn)
        if keys:
            df = _dedup_batch_dataframe(df, keys, sequence_by)
        return df

    return _mv


# ---------------------------------------------------------------------------
# Dynamic Table Registration
# ---------------------------------------------------------------------------
try:
    _SILVER_DEFINITIONS = load_silver_definitions(_SILVER_DIR)
except ValueError as e:
    raise ValueError(str(e)) from None

for _defn in _SILVER_DEFINITIONS:
    _table_name = _defn["table_name"]
    _table_type = _defn["type"]
    _schema = _defn["schema"]
    _cluster = _defn.get("cluster_by", None)
    _query = _defn.get("query", None)
    _transform_fn = _defn.get("transform", None)

    if _table_type == "streaming":
        _scd = _defn["scd_type"]
        _seq_by = _defn["sequence_by"]
        _audit = _defn.get("audit_columns", None)
        if _scd == 4:
            _create_scd4_tables(
                table_name=_table_name,
                schema=_schema,
                keys=_defn["keys"],
                sequence_by=_seq_by,
                audit_columns=_audit,
                query=_query,
                transform_fn=_transform_fn,
                cluster_by=_cluster,
            )
        else:
            _create_streaming_scd_table(
                table_name=_table_name,
                schema=_schema,
                keys=_defn["keys"],
                scd_type=_scd,
                sequence_by=_seq_by,
                audit_columns=_audit,
                query=_query,
                transform_fn=_transform_fn,
                cluster_by=_cluster,
            )
    elif _table_type == "materialized_view":
        _create_materialized_view(
            table_name=_table_name,
            schema=_schema,
            keys=_defn.get("keys", None),
            sequence_by=_defn.get("sequence_by", None),
            query=_query,
            transform_fn=_transform_fn,
            cluster_by=_cluster,
        )
