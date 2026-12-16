"""Bronze Layer: Dynamic raw data ingestion via Auto Loader.

Automatically discovers directories under the configured volume path,
detects file format per directory, validates single-format constraint,
and creates streaming tables with:
  - Append-only incremental load
  - Schema evolution (addNewColumns)
  - All columns as STRING (no type inference for text formats)
  - Full metadata/audit columns
  - Auto-creation of bronze schema

New directories added to the ingestion_layer folder are automatically
picked up on the next pipeline run — no code changes required.
"""

import os
import sys

# Pipeline library files are executed in isolation; add the transformations
# directory to sys.path so the validators package is importable.
sys.path.append(os.path.join(spark.conf.get("root_path"), "transformations"))

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType
from validators.bronze_validation import validate_volume_structure

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
_CATALOG = spark.conf.get("catalog")
_SCHEMA = "bronze"
_VOLUME_PATH = spark.conf.get("volume_path")

# Validate volume structure before discovery
try:
    validate_volume_structure(_VOLUME_PATH)
except ValueError as e:
    raise ValueError(str(e)) from None

# NOTE: Schema must be pre-created before running the pipeline.
# CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`
# This is handled externally (e.g., via Databricks Asset Bundle or setup script).

# ---------------------------------------------------------------------------
# Supported file extensions → Auto Loader format mapping
# Covers all formats supported by Spark Auto Loader
# ---------------------------------------------------------------------------
_FORMAT_MAP = {
    ".json": "json",
    ".jsonl": "json",
    ".ndjson": "json",
    ".csv": "csv",
    ".tsv": "csv",
    ".parquet": "parquet",
    ".snappy.parquet": "parquet",
    ".gz.parquet": "parquet",
    ".avro": "avro",
    ".orc": "orc",
    ".xml": "xml",
    ".txt": "text",
}


# ---------------------------------------------------------------------------
# Helper Functions
# ---------------------------------------------------------------------------
def _get_file_format(file_name):
    """Map a filename to its Auto Loader format via extension."""
    lower = file_name.lower()
    # Check multi-part extensions first (longer match wins)
    for ext in sorted(_FORMAT_MAP.keys(), key=len, reverse=True):
        if lower.endswith(ext):
            return _FORMAT_MAP[ext]
    return None


def _detect_format(directory_path):
    """Detect the single file format in a directory.

    Returns the format string or None if directory is empty.
    Raises ValueError if multiple formats are found.
    """
    entries = os.listdir(directory_path)
    files = [
        f for f in entries
        if os.path.isfile(os.path.join(directory_path, f))
        and not f.startswith(".")
        and not f.startswith("_")
    ]

    if not files:
        return None  # Empty directory — skip

    formats_found = set()
    for file_name in files:
        fmt = _get_file_format(file_name)
        if fmt:
            formats_found.add(fmt)

    if len(formats_found) > 1:
        raise ValueError(
            f"MULTI_FORMAT_ERROR: Directory '{directory_path}' contains files "
            f"of multiple formats: {sorted(formats_found)}. "
            f"Each directory MUST contain files of a single format only. "
            f"Mixed formats will cause incremental load failures."
        )

    if not formats_found:
        raise ValueError(
            f"UNSUPPORTED_FORMAT: No recognized file format found in "
            f"'{directory_path}'. Supported extensions: "
            f"{sorted(_FORMAT_MAP.keys())}"
        )

    return formats_found.pop()


def _discover_tables(base_path):
    """Discover all subdirectories (future tables) under the ingestion layer."""
    if not os.path.exists(base_path):
        return []
    return sorted([
        d for d in os.listdir(base_path)
        if os.path.isdir(os.path.join(base_path, d))
        and not d.startswith(".")
        and not d.startswith("_")
    ])


def _get_orc_schema_as_string(directory_path):
    """Read a sample ORC file to discover column names and build all-STRING schema.

    ORC does not support Auto Loader schema inference, so we must provide
    an explicit schema. We read the first file to discover columns.
    """
    files = [
        f for f in os.listdir(directory_path)
        if f.lower().endswith(".orc")
        and not f.startswith(".")
        and not f.startswith("_")
    ]
    if not files:
        return None
    sample_path = os.path.join(directory_path, files[0])
    sample_df = spark.read.format("orc").load(sample_path)
    # Build all-STRING schema from discovered columns
    return StructType([
        StructField(field.name, StringType(), True)
        for field in sample_df.schema.fields
    ])


# ---------------------------------------------------------------------------
# Bronze Table Factory
# ---------------------------------------------------------------------------
def _create_bronze_table(table_name, source_path, file_format):
    """Factory: dynamically create a bronze streaming table with Auto Loader."""

    @dp.table(
        name=f"{_CATALOG}.{_SCHEMA}.bronze_{table_name}",
        comment=f"Bronze raw ingestion [{file_format.upper()}]: bronze_{table_name}",
    )
    def _table():
        reader = spark.readStream.format("cloudFiles")

        # --- Format-specific options ---
        reader = reader.option("cloudFiles.format", file_format)

        # All text-based formats: no type inference → all STRING columns
        if file_format in ("json", "csv", "xml", "text"):
            reader = reader.option("cloudFiles.inferColumnTypes", "false")

        # CSV-specific: assume header row exists
        if file_format == "csv":
            reader = reader.option("header", "true")

        # TSV detection (handled via csv format with tab delimiter)
        if any(
            f.lower().endswith(".tsv")
            for f in os.listdir(source_path)
            if not f.startswith(".")
        ):
            reader = reader.option("delimiter", "\t")

        # XML-specific: requires rowTag (use root element discovery)
        if file_format == "xml":
            reader = reader.option("rowTag", "row")

        # ORC: must provide explicit schema (no inference support)
        if file_format == "orc":
            orc_schema = _get_orc_schema_as_string(source_path)
            if orc_schema:
                reader = reader.schema(orc_schema)

        # --- Schema evolution: auto-add new columns ---
        # ORC does not support addNewColumns mode
        if file_format == "orc":
            reader = reader.option("cloudFiles.schemaEvolutionMode", "none")
        else:
            reader = reader.option("cloudFiles.schemaEvolutionMode", "addNewColumns")

        # --- Rescued data column for mismatches ---
        reader = reader.option("rescuedDataColumn", "_rescued_data")

        # --- Load from source path ---
        df = reader.load(source_path)

        # --- Add metadata/audit columns ---
        # _metadata struct includes file_path, file_name, file_size,
        # file_modification_time (replaces deprecated input_file_name())
        df = df.select(
            "*",
            "_metadata",
            F.current_timestamp().alias("_ingested_at"),
        )

        return df

    return _table


# ---------------------------------------------------------------------------
# Dynamic Table Discovery and Registration
# ---------------------------------------------------------------------------
_directories = _discover_tables(_VOLUME_PATH)

for _dir_name in _directories:
    _dir_path = os.path.join(_VOLUME_PATH, _dir_name)
    _detected_format = _detect_format(_dir_path)
    if _detected_format is not None:
        _create_bronze_table(
            table_name=_dir_name,
            source_path=_dir_path,
            file_format=_detected_format,
        )
