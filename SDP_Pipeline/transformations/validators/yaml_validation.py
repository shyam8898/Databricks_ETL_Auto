"""YAML validation for silver and gold definitions."""

import os
import glob
import sys
import yaml

# Pipeline library files are executed in isolation; add the transformations
# directory to sys.path so the validators package is importable. When this
# module is instead imported by another library (silver/gold), that library
# has already set up sys.path and spark is not defined here, so skip.
try:
    sys.path.append(os.path.join(spark.conf.get("root_path"), "transformations"))
except NameError:
    pass

from validators.python_validation import (
    validate_only_python_files,
    load_python_module,
    validate_silver_pyspark,
    validate_gold_pyspark,
)

_VALID_TYPES = {"streaming", "materialized_view"}
_VALID_SCD_TYPES = {1, 2, 4}

# Required fields per type
_STREAMING_REQUIRED = {"table_name", "type", "schema", "scd_type", "keys", "sequence_by", "query"}
_MV_REQUIRED = {"table_name", "type", "schema", "query"}
_GOLD_REQUIRED = {"table_name", "schema", "query"}

# Optional fields per type
_STREAMING_OPTIONAL = {"cluster_by", "audit_columns"}
_MV_OPTIONAL = {"cluster_by", "keys", "sequence_by"}
_GOLD_OPTIONAL = {"cluster_by", "keys", "sequence_by"}

# Allowed = required + optional
_STREAMING_ALLOWED = _STREAMING_REQUIRED | _STREAMING_OPTIONAL
_MV_ALLOWED = _MV_REQUIRED | _MV_OPTIONAL
_GOLD_ALLOWED = _GOLD_REQUIRED | _GOLD_OPTIONAL


def _parse_yaml_file(yaml_path):
    file_name = os.path.basename(yaml_path)
    try:
        with open(yaml_path, "r") as f:
            return yaml.safe_load(f)
    except yaml.YAMLError as e:
        raise ValueError(f"[{file_name}] Invalid YAML syntax: {e}")


def _validate_multiline_select_query(query, file_name, *, require_stream, forbid_stream, layer_label):
    if not isinstance(query, str) or not query.strip():
        raise ValueError(
            f"[{file_name}] 'query' must be a non-empty string. "
            f"Use the | (pipe) operator for multi-line SQL."
        )
    if "\n" not in query:
        raise ValueError(
            f"[{file_name}] 'query' must be a multi-line string using the | operator. "
            f"Single-line queries are not allowed."
        )

    query_upper = query.strip().upper()
    if not query_upper.startswith("SELECT"):
        raise ValueError(
            f"[{file_name}] 'query' must start with SELECT. "
            f"Found: '{query.strip().split(chr(10))[0][:50]}...'"
        )
    if " FROM " not in query_upper and "\nFROM " not in query_upper:
        raise ValueError(f"[{file_name}] 'query' must contain a FROM clause.")
    if require_stream and "STREAM " not in query_upper:
        raise ValueError(
            f"[{file_name}] Streaming type requires 'STREAM' keyword in query.\n\n"
            f"  Current (incorrect):\n"
            f"    SELECT * FROM catalog.schema.table\n\n"
            f"  Correct — add STREAM for streaming tables:\n"
            f"    SELECT * FROM STREAM catalog.schema.table"
        )
    if forbid_stream and "STREAM " in query_upper:
        raise ValueError(
            f"[{file_name}] {layer_label} queries must NOT use 'STREAM'. "
            f"Materialized views require batch reads.\n\n"
            f"  Current (incorrect):\n"
            f"    SELECT * FROM STREAM catalog.schema.table\n\n"
            f"  Correct — remove STREAM for materialized views:\n"
            f"    SELECT * FROM catalog.schema.table\n\n"
            f"  If you need streaming, change type to \"streaming\" and add "
            f"scd_type and keys."
        )


def validate_silver_yaml(defn, file_path):
    """Validate one silver YAML definition."""
    file_name = os.path.basename(file_path)

    if not isinstance(defn, dict):
        raise ValueError(
            f"[{file_name}] Invalid YAML structure. "
            f"Expected a mapping (dict), got: {type(defn).__name__}"
        )

    if "type" not in defn:
        raise ValueError(
            f"[{file_name}] Missing required field: 'type'. "
            f"Must be exactly one of: {sorted(_VALID_TYPES)}"
        )
    if defn["type"] not in _VALID_TYPES:
        raise ValueError(
            f"[{file_name}] Invalid 'type': '{defn['type']}'. "
            f"Must be exactly one of: {sorted(_VALID_TYPES)}"
        )

    table_type = defn["type"]
    if table_type == "streaming":
        required_fields = _STREAMING_REQUIRED
        allowed_fields = _STREAMING_ALLOWED
    else:
        required_fields = _MV_REQUIRED
        allowed_fields = _MV_ALLOWED

    unknown_fields = set(defn.keys()) - allowed_fields
    if unknown_fields:
        raise ValueError(
            f"[{file_name}] Unknown field(s): {sorted(unknown_fields)}. "
            f"For type='{table_type}', allowed fields are: {sorted(allowed_fields)}"
        )

    missing_fields = required_fields - set(defn.keys())
    if missing_fields:
        raise ValueError(
            f"[{file_name}] Missing required field(s): {sorted(missing_fields)}. "
            f"For type='{table_type}', required fields are: {sorted(required_fields)}"
        )

    if not isinstance(defn["table_name"], str) or not defn["table_name"].strip():
        raise ValueError(f"[{file_name}] 'table_name' must be a non-empty string in quotes.")

    if not isinstance(defn["schema"], str) or not defn["schema"].strip():
        raise ValueError(
            f"[{file_name}] 'schema' must be a non-empty string "
            f"(the Unity Catalog schema to publish to, e.g. 'crucible')."
        )

    if "keys" in defn:
        keys = defn["keys"]
        if not isinstance(keys, list) or len(keys) == 0:
            raise ValueError(
                f"[{file_name}] 'keys' must be a non-empty list of column names. "
                f"Format: - \"column_name\""
            )
        for i, key_name in enumerate(keys):
            if not isinstance(key_name, str) or not key_name.strip():
                raise ValueError(
                    f"[{file_name}] 'keys[{i}]' must be a non-empty string in quotes."
                )
    elif table_type == "streaming":
        raise ValueError(
            f"[{file_name}] Missing required field: 'keys'. "
            f"Streaming tables require key columns for Auto CDC."
        )

    if table_type == "streaming":
        if defn["scd_type"] not in _VALID_SCD_TYPES:
            raise ValueError(
                f"[{file_name}] Invalid 'scd_type': {defn['scd_type']}. "
                f"Must be one of: {sorted(_VALID_SCD_TYPES)}"
            )
        if not isinstance(defn["sequence_by"], str) or not defn["sequence_by"].strip():
            raise ValueError(
                f"[{file_name}] 'sequence_by' must be a non-empty string "
                f"(the column used for ordering changes, e.g. '_ingested_at')."
            )

    # Streaming type requires STREAM keyword; MV type forbids it
    if table_type == "streaming":
        require_stream = True
        forbid_stream = False
        label = "Silver streaming"
    else:
        require_stream = False
        forbid_stream = True
        label = "Silver materialized view"

    _validate_multiline_select_query(
        defn["query"],
        file_name,
        require_stream=require_stream,
        forbid_stream=forbid_stream,
        layer_label=label,
    )

    # Validate optional 'cluster_by' if present
    if "cluster_by" in defn:
        _validate_cluster_by(defn["cluster_by"], file_name)

    # Validate optional 'sequence_by' for MV (used for dedup ordering)
    if table_type == "materialized_view" and "sequence_by" in defn:
        if not isinstance(defn["sequence_by"], str) or not defn["sequence_by"].strip():
            raise ValueError(
                f"[{file_name}] 'sequence_by' must be a non-empty string "
                f"(the column used for ordering, e.g. '_ingested_at')."
            )

    # Validate optional 'audit_columns' if present (streaming only)
    if "audit_columns" in defn:
        ac = defn["audit_columns"]
        if not isinstance(ac, list) or len(ac) == 0:
            raise ValueError(
                f"[{file_name}] 'audit_columns' must be a non-empty list of column names. "
                f"Format: - \"column_name\""
            )
        for i, col_name in enumerate(ac):
            if not isinstance(col_name, str) or not col_name.strip():
                raise ValueError(
                    f"[{file_name}] 'audit_columns[{i}]' must be a non-empty string."
                )


def validate_gold_yaml(defn, file_path):
    """Validate one gold YAML definition."""
    file_name = os.path.basename(file_path)

    if not isinstance(defn, dict):
        raise ValueError(
            f"[{file_name}] Invalid YAML structure. "
            f"Expected a mapping (dict), got: {type(defn).__name__}"
        )

    unknown_fields = set(defn.keys()) - _GOLD_ALLOWED
    if unknown_fields:
        raise ValueError(
            f"[{file_name}] Unknown field(s): {sorted(unknown_fields)}. "
            f"Allowed fields: {sorted(_GOLD_ALLOWED)}"
        )

    missing_fields = _GOLD_REQUIRED - set(defn.keys())
    if missing_fields:
        raise ValueError(
            f"[{file_name}] Missing required field(s): {sorted(missing_fields)}. "
            f"Required: {sorted(_GOLD_REQUIRED)}"
        )

    if not isinstance(defn["table_name"], str) or not defn["table_name"].strip():
        raise ValueError(f"[{file_name}] 'table_name' must be a non-empty string.")

    if not isinstance(defn["schema"], str) or not defn["schema"].strip():
        raise ValueError(
            f"[{file_name}] 'schema' must be a non-empty string "
            f"(the Unity Catalog schema to publish to, e.g. 'crucible')."
        )

    # Validate optional 'keys' if present
    if "keys" in defn:
        keys = defn["keys"]
        if not isinstance(keys, list) or len(keys) == 0:
            raise ValueError(
                f"[{file_name}] 'keys' must be a non-empty list of column names."
            )
        for i, key_name in enumerate(keys):
            if not isinstance(key_name, str) or not key_name.strip():
                raise ValueError(
                    f"[{file_name}] 'keys[{i}]' must be a non-empty string in quotes."
                )

    _validate_multiline_select_query(
        defn["query"],
        file_name,
        require_stream=False,
        forbid_stream=True,
        layer_label="Gold",
    )

    # Validate optional 'sequence_by' (used for dedup ordering)
    if "sequence_by" in defn:
        if not isinstance(defn["sequence_by"], str) or not defn["sequence_by"].strip():
            raise ValueError(
                f"[{file_name}] 'sequence_by' must be a non-empty string "
                f"(the column used for ordering, e.g. '_ingested_at')."
            )

    # Validate optional 'cluster_by' if present
    if "cluster_by" in defn:
        _validate_cluster_by(defn["cluster_by"], file_name)


def _validate_cluster_by(value, file_name):
    """Validate cluster_by: must be either 'auto' or a list of column names."""
    # "auto" mode
    if isinstance(value, str):
        if value.lower() != "auto":
            raise ValueError(
                f"[{file_name}] 'cluster_by' string value must be \"auto\". "
                f"Got: '{value}'. Use \"auto\" for automatic clustering "
                f"or provide a list of column names."
            )
        return

    # Explicit column list
    if isinstance(value, list):
        if len(value) == 0:
            raise ValueError(
                f"[{file_name}] 'cluster_by' list must not be empty. "
                f"Provide column names or use \"auto\"."
            )
        for i, col in enumerate(value):
            if not isinstance(col, str) or not col.strip():
                raise ValueError(
                    f"[{file_name}] 'cluster_by[{i}]' must be a non-empty string in quotes."
                )
        return

    # Invalid type
    raise ValueError(
        f"[{file_name}] 'cluster_by' must be either \"auto\" or a list of column names. "
        f"Got type: {type(value).__name__}"
    )


def _validate_only_yaml_files(directory_path, layer_name):
    """Check that a directory contains ONLY .yaml files (no other file types)."""
    if not os.path.exists(directory_path):
        return

    non_yaml_files = []
    for entry in os.listdir(directory_path):
        full_path = os.path.join(directory_path, entry)
        if not os.path.isfile(full_path):
            continue
        if entry.startswith(".") or entry.startswith("_"):
            continue
        if not entry.lower().endswith(".yaml"):
            non_yaml_files.append(entry)

    if non_yaml_files:
        file_list = "\n".join(
            f"  - {f} (path: {os.path.join(directory_path, f)})"
            for f in sorted(non_yaml_files)
        )
        raise ValueError(
            f"[INVALID_FILE_TYPE] The {layer_name}/ directory accepts ONLY .yaml files. "
            f"Found {len(non_yaml_files)} non-YAML file(s) that do not belong here.\n\n"
            f"Files to remove:\n{file_list}\n\n"
            f"Please remove these files from the {layer_name}/ directory. "
            f"Only .yaml table definition files are allowed."
        )


# ---------------------------------------------------------------------------
# Unified loaders (scan sql/ and pyspark/ subdirectories)
# ---------------------------------------------------------------------------
def load_silver_definitions(directory_path):
    """Load and validate all silver definitions from sql/ and pyspark/ subdirs."""
    sql_dir = os.path.join(directory_path, "sql")
    pyspark_dir = os.path.join(directory_path, "pyspark")

    definitions = []

    # SQL (YAML) definitions
    if os.path.isdir(sql_dir):
        _validate_only_yaml_files(sql_dir, "silver/sql")
        for yaml_path in sorted(glob.glob(os.path.join(sql_dir, "*.yaml"))):
            defn = _parse_yaml_file(yaml_path)
            validate_silver_yaml(defn, yaml_path)
            definitions.append(defn)

    # PySpark definitions
    if os.path.isdir(pyspark_dir):
        validate_only_python_files(pyspark_dir, "silver")
        for py_path in sorted(glob.glob(os.path.join(pyspark_dir, "*.py"))):
            module = load_python_module(py_path)
            defn = validate_silver_pyspark(module, py_path)
            definitions.append(defn)

    return definitions


def load_gold_definitions(directory_path):
    """Load and validate all gold definitions from sql/ and pyspark/ subdirs."""
    sql_dir = os.path.join(directory_path, "sql")
    pyspark_dir = os.path.join(directory_path, "pyspark")

    definitions = []

    # SQL (YAML) definitions
    if os.path.isdir(sql_dir):
        _validate_only_yaml_files(sql_dir, "gold/sql")
        for yaml_path in sorted(glob.glob(os.path.join(sql_dir, "*.yaml"))):
            defn = _parse_yaml_file(yaml_path)
            validate_gold_yaml(defn, yaml_path)
            definitions.append(defn)

    # PySpark definitions
    if os.path.isdir(pyspark_dir):
        validate_only_python_files(pyspark_dir, "gold")
        for py_path in sorted(glob.glob(os.path.join(pyspark_dir, "*.py"))):
            module = load_python_module(py_path)
            defn = validate_gold_pyspark(module, py_path)
            definitions.append(defn)

    return definitions
