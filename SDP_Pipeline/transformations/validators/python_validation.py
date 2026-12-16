"""PySpark transform validation for silver and gold definitions."""

import os
import inspect
import importlib.util

_VALID_TYPES = {"streaming", "materialized_view"}
_VALID_SCD_TYPES = {1, 2, 4}

# Required module-level attributes for PySpark silver transforms
_PYSPARK_SILVER_STREAMING_REQUIRED = {"TABLE_NAME", "TYPE", "SCHEMA", "SCD_TYPE", "KEYS", "SEQUENCE_BY"}
_PYSPARK_SILVER_MV_REQUIRED = {"TABLE_NAME", "TYPE", "SCHEMA"}
_PYSPARK_SILVER_MV_OPTIONAL_ATTRS = {"KEYS", "CLUSTER_BY", "SEQUENCE_BY"}
_PYSPARK_SILVER_STREAMING_OPTIONAL_ATTRS = {"CLUSTER_BY", "AUDIT_COLUMNS"}

# Required module-level attributes for PySpark gold transforms
_PYSPARK_GOLD_REQUIRED = {"TABLE_NAME", "SCHEMA"}
_PYSPARK_GOLD_OPTIONAL_ATTRS = {"CLUSTER_BY", "KEYS", "SEQUENCE_BY"}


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


def _validate_has_streaming_read(module, file_name):
    """Check that a streaming transform uses streaming reads."""
    try:
        source = inspect.getsource(module.transform)
    except (OSError, TypeError):
        return  # Can't inspect source — skip check
    if "readStream" not in source:
        raise ValueError(
            f"[{file_name}] Streaming type requires streaming reads "
            f"(readStream). Use spark.readStream.table instead of "
            f"spark.read.table.\n\n"
            f"  Current (incorrect):\n"
            f"    df = spark.read.table(\"catalog.schema.table\")\n\n"
            f"  Correct — use spark.readStream.table for streaming tables:\n"
            f"    df = spark.readStream.table(\"catalog.schema.table\")\n\n"
            f"  If you need batch reads, change TYPE to \"materialized_view\" "
            f"and remove SCD_TYPE."
        )


def _validate_no_streaming_read(module, file_name):
    """Check that a materialized_view transform does not use streaming reads."""
    try:
        source = inspect.getsource(module.transform)
    except (OSError, TypeError):
        return  # Can't inspect source — skip check
    if "readStream" in source:
        raise ValueError(
            f"[{file_name}] Materialized views cannot use streaming reads "
            f"(readStream). Use batch reads instead.\n\n"
            f"  Current (incorrect):\n"
            f"    df = spark.readStream.table(\"catalog.schema.table\")\n\n"
            f"  Correct — use spark.read.table for materialized views:\n"
            f"    df = spark.read.table(\"catalog.schema.table\")\n\n"
            f"  If you need streaming, change TYPE to \"streaming\" and add "
            f"SCD_TYPE and KEYS."
        )


def _validate_transform_signature(transform_fn, file_name):
    """Validate that transform accepts exactly one parameter named 'spark'."""
    sig = inspect.signature(transform_fn)
    params = list(sig.parameters.keys())
    if len(params) != 1 or params[0] != "spark":
        raise ValueError(
            f"[{file_name}] 'transform' function must accept exactly one parameter "
            f"named 'spark'. "
            f"Expected: def transform(spark): ... "
            f"Got: def transform({', '.join(params)}): ..."
        )


def validate_only_python_files(directory_path, layer_name):
    """Check that a directory contains ONLY .py files."""
    if not os.path.exists(directory_path):
        return

    bad_files = []
    for entry in os.listdir(directory_path):
        full_path = os.path.join(directory_path, entry)
        if not os.path.isfile(full_path):
            continue
        if entry.startswith(".") or entry.startswith("_"):
            continue
        if not entry.lower().endswith(".py"):
            bad_files.append(entry)

    if bad_files:
        file_list = "\n".join(
            f"  - {f} (path: {os.path.join(directory_path, f)})"
            for f in sorted(bad_files)
        )
        raise ValueError(
            f"[INVALID_FILE_TYPE] The {layer_name}/pyspark/ directory accepts ONLY .py files. "
            f"Found {len(bad_files)} non-Python file(s) that do not belong here.\n\n"
            f"Files to remove:\n{file_list}\n\n"
            f"Please remove these files. "
            f"Only .py transform files are allowed in the pyspark/ directory."
        )


# ---------------------------------------------------------------------------
# Python transform module loading
# ---------------------------------------------------------------------------
def load_python_module(file_path):
    """Dynamically load a Python file as a module."""
    module_name = os.path.splitext(os.path.basename(file_path))[0]
    spec = importlib.util.spec_from_file_location(module_name, file_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def validate_silver_pyspark(module, file_path):
    """Validate a silver PySpark transform module and return a definition dict."""
    file_name = os.path.basename(file_path)

    # Must have a transform function
    if not hasattr(module, "transform") or not callable(module.transform):
        raise ValueError(
            f"[{file_name}] Missing 'transform' function. "
            f"The module must define: def transform(spark): ..."
        )
    _validate_transform_signature(module.transform, file_name)

    # Must have TABLE_NAME
    if not hasattr(module, "TABLE_NAME"):
        raise ValueError(f"[{file_name}] Missing required attribute: TABLE_NAME")
    if not isinstance(module.TABLE_NAME, str) or not module.TABLE_NAME.strip():
        raise ValueError(f"[{file_name}] TABLE_NAME must be a non-empty string.")

    # Must have SCHEMA
    if not hasattr(module, "SCHEMA"):
        raise ValueError(f"[{file_name}] Missing required attribute: SCHEMA")
    if not isinstance(module.SCHEMA, str) or not module.SCHEMA.strip():
        raise ValueError(
            f"[{file_name}] SCHEMA must be a non-empty string "
            f"(the Unity Catalog schema to publish to, e.g. 'crucible')."
        )

    # Must have TYPE
    if not hasattr(module, "TYPE"):
        raise ValueError(f"[{file_name}] Missing required attribute: TYPE")
    if module.TYPE not in _VALID_TYPES:
        raise ValueError(
            f"[{file_name}] Invalid TYPE: '{module.TYPE}'. "
            f"Must be one of: {sorted(_VALID_TYPES)}"
        )

    table_type = module.TYPE

    # Check required attributes based on type
    if table_type == "streaming":
        required = _PYSPARK_SILVER_STREAMING_REQUIRED
    else:
        required = _PYSPARK_SILVER_MV_REQUIRED

    missing = [attr for attr in required if not hasattr(module, attr)]
    if missing:
        raise ValueError(
            f"[{file_name}] Missing required attribute(s): {sorted(missing)}. "
            f"For TYPE='{table_type}', required: {sorted(required)}"
        )

    # Validate KEYS (required for streaming, optional for MV)
    if hasattr(module, "KEYS"):
        if not isinstance(module.KEYS, list) or len(module.KEYS) == 0:
            raise ValueError(
                f"[{file_name}] KEYS must be a non-empty list of column names."
            )
        for i, k in enumerate(module.KEYS):
            if not isinstance(k, str) or not k.strip():
                raise ValueError(f"[{file_name}] KEYS[{i}] must be a non-empty string.")
    elif table_type == "streaming":
        raise ValueError(
            f"[{file_name}] Missing required attribute: KEYS. "
            f"Streaming tables require key columns for Auto CDC."
        )

    if table_type == "streaming":
        if module.SCD_TYPE not in _VALID_SCD_TYPES:
            raise ValueError(
                f"[{file_name}] Invalid SCD_TYPE: {module.SCD_TYPE}. "
                f"Must be one of: {sorted(_VALID_SCD_TYPES)}"
            )
        if not isinstance(module.SEQUENCE_BY, str) or not module.SEQUENCE_BY.strip():
            raise ValueError(
                f"[{file_name}] SEQUENCE_BY must be a non-empty string "
                f"(the column used for ordering changes, e.g. '_ingested_at')."
            )
        # Streaming tables must use streaming reads
        _validate_has_streaming_read(module, file_name)
    else:
        # Materialized views must NOT use streaming reads
        _validate_no_streaming_read(module, file_name)

    # Validate optional CLUSTER_BY
    cluster_by = getattr(module, "CLUSTER_BY", None)
    if cluster_by is not None:
        _validate_cluster_by(cluster_by, file_name)

    # Build definition dict (same shape as YAML definitions + transform key)
    defn = {
        "table_name": module.TABLE_NAME,
        "type": module.TYPE,
        "schema": module.SCHEMA,
        "transform": module.transform,
    }
    if hasattr(module, "KEYS"):
        defn["keys"] = module.KEYS
    if table_type == "streaming":
        defn["scd_type"] = module.SCD_TYPE
        defn["sequence_by"] = module.SEQUENCE_BY
        audit_columns = getattr(module, "AUDIT_COLUMNS", None)
        if audit_columns is not None:
            if not isinstance(audit_columns, list) or len(audit_columns) == 0:
                raise ValueError(
                    f"[{file_name}] AUDIT_COLUMNS must be a non-empty list of column names."
                )
            for i, col_name in enumerate(audit_columns):
                if not isinstance(col_name, str) or not col_name.strip():
                    raise ValueError(
                        f"[{file_name}] AUDIT_COLUMNS[{i}] must be a non-empty string."
                    )
            defn["audit_columns"] = audit_columns
    # MV: optional SEQUENCE_BY for dedup ordering
    if table_type == "materialized_view":
        seq_by = getattr(module, "SEQUENCE_BY", None)
        if seq_by is not None:
            if not isinstance(seq_by, str) or not seq_by.strip():
                raise ValueError(
                    f"[{file_name}] SEQUENCE_BY must be a non-empty string."
                )
            defn["sequence_by"] = seq_by
    if cluster_by is not None:
        defn["cluster_by"] = cluster_by
    return defn


def validate_gold_pyspark(module, file_path):
    """Validate a gold PySpark transform module and return a definition dict."""
    file_name = os.path.basename(file_path)

    if not hasattr(module, "transform") or not callable(module.transform):
        raise ValueError(
            f"[{file_name}] Missing 'transform' function. "
            f"The module must define: def transform(spark): ..."
        )
    _validate_transform_signature(module.transform, file_name)

    if not hasattr(module, "TABLE_NAME"):
        raise ValueError(f"[{file_name}] Missing required attribute: TABLE_NAME")
    if not isinstance(module.TABLE_NAME, str) or not module.TABLE_NAME.strip():
        raise ValueError(f"[{file_name}] TABLE_NAME must be a non-empty string.")

    # Must have SCHEMA
    if not hasattr(module, "SCHEMA"):
        raise ValueError(f"[{file_name}] Missing required attribute: SCHEMA")
    if not isinstance(module.SCHEMA, str) or not module.SCHEMA.strip():
        raise ValueError(
            f"[{file_name}] SCHEMA must be a non-empty string "
            f"(the Unity Catalog schema to publish to, e.g. 'crucible')."
        )

    # Gold is always a materialized view — must NOT use streaming reads
    _validate_no_streaming_read(module, file_name)

    cluster_by = getattr(module, "CLUSTER_BY", None)
    if cluster_by is not None:
        _validate_cluster_by(cluster_by, file_name)

    # Validate optional KEYS
    keys = getattr(module, "KEYS", None)
    if keys is not None:
        if not isinstance(keys, list) or len(keys) == 0:
            raise ValueError(
                f"[{file_name}] KEYS must be a non-empty list of column names."
            )
        for i, k in enumerate(keys):
            if not isinstance(k, str) or not k.strip():
                raise ValueError(f"[{file_name}] KEYS[{i}] must be a non-empty string.")

    defn = {
        "table_name": module.TABLE_NAME,
        "schema": module.SCHEMA,
        "transform": module.transform,
    }
    if keys is not None:
        defn["keys"] = keys
    # Optional SEQUENCE_BY for dedup ordering
    seq_by = getattr(module, "SEQUENCE_BY", None)
    if seq_by is not None:
        if not isinstance(seq_by, str) or not seq_by.strip():
            raise ValueError(
                f"[{file_name}] SEQUENCE_BY must be a non-empty string."
            )
        defn["sequence_by"] = seq_by
    if cluster_by is not None:
        defn["cluster_by"] = cluster_by
    return defn
