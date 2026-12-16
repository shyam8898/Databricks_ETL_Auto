"""Gold Layer: Dynamic business aggregations and metrics.

Dynamically creates materialized views by scanning the gold/ directory for definitions.
Supports both SQL (YAML in gold/sql/) and PySpark (Python in gold/pyspark/).

SQL (YAML) format — gold/sql/<table_name>.yaml:
  table_name: "my_metric"
  schema: "crucible"           # required: Unity Catalog schema to publish to
  keys: ["col1", "col2"]       # optional: enables dedup by key columns
  sequence_by: "_ingested_at"  # optional: dedup ordering (DESC)
  cluster_by: "auto"           # optional
  query: |
    SELECT ... FROM silver_table GROUP BY ALL

PySpark format — gold/pyspark/<table_name>.py:
  TABLE_NAME = "my_metric"
  SCHEMA = "crucible"          # required: Unity Catalog schema to publish to
  KEYS = ["col1", "col2"]      # optional: enables dedup by key columns
  CLUSTER_BY = None            # optional
  SEQUENCE_BY = "_ingested_at"  # optional: dedup ordering (DESC)
  def transform(spark):        # PySpark transformation → returns DataFrame
      ...

New gold tables: add a .yaml in gold/sql/ or a .py in gold/pyspark/.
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
from validators.yaml_validation import load_gold_definitions

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
_CATALOG = spark.conf.get("catalog")

# Derive path to gold/ directory from pipeline root
_ROOT_DIR = spark.conf.get("root_path")
_GOLD_DIR = os.path.join(_ROOT_DIR, "gold")


# ---------------------------------------------------------------------------
# YAML definitions
# ---------------------------------------------------------------------------
# Shared parsing and validation lives in transformations/validators/yaml_validation.py


# ---------------------------------------------------------------------------
# Materialized View Factory
# ---------------------------------------------------------------------------
def _resolve_cluster_by(cluster_by_value):
    """Resolve cluster_by YAML value into API kwargs."""
    if cluster_by_value is None:
        return {}
    if isinstance(cluster_by_value, str) and cluster_by_value.lower() == "auto":
        return {"cluster_by_auto": True}
    return {"cluster_by": cluster_by_value}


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


def _create_gold_view(table_name, schema, keys=None, sequence_by=None, query=None,
                      transform_fn=None, cluster_by=None):
    """Create a gold materialized view with optional dedup by key columns."""
    fq_name = f"{_CATALOG}.{schema}.gold_{table_name}_mv"

    @dp.materialized_view(
        name=fq_name,
        comment=f"Gold [MV]: gold_{table_name}_mv",
        **_resolve_cluster_by(cluster_by),
    )
    def _mv():
        if transform_fn:
            df = transform_fn(spark)
        else:
            df = spark.sql(query)
        if keys:
            df = _dedup_batch_dataframe(df, keys, sequence_by)
        return df

    return _mv


# ---------------------------------------------------------------------------
# Dynamic Table Registration
# ---------------------------------------------------------------------------
try:
    _GOLD_DEFINITIONS = load_gold_definitions(_GOLD_DIR)
except ValueError as e:
    raise ValueError(str(e)) from None

for _defn in _GOLD_DEFINITIONS:
    _create_gold_view(
        table_name=_defn["table_name"],
        schema=_defn["schema"],
        keys=_defn.get("keys", None),
        sequence_by=_defn.get("sequence_by", None),
        query=_defn.get("query", None),
        transform_fn=_defn.get("transform", None),
        cluster_by=_defn.get("cluster_by", None),
    )
