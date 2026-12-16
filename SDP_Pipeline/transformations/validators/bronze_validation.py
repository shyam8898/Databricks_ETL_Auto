"""Bronze layer validation for the ingestion volume structure.

Validates the volume path before bronze table discovery:
  1. No loose files at the root of the volume path — only directories allowed
  2. No empty directories — every directory must contain at least one data file

Raises ValueError with a clear message identifying the offending file/directory
and its full path so the user can take action.
"""

import os


def validate_volume_structure(volume_path):
    """Validate that the ingestion volume has a clean directory structure.

    Rules:
      - The volume root must contain ONLY directories (no loose files).
      - Each directory must contain at least one file (no empty directories).

    Raises:
        ValueError: If any loose file or empty directory is found.
    """
    if not os.path.exists(volume_path):
        raise ValueError(
            f"[VOLUME_NOT_FOUND] Volume path does not exist: '{volume_path}'. "
            f"Verify the 'volume_path' pipeline parameter."
        )

    entries = os.listdir(volume_path)
    errors = []

    # --- Check 1: No loose files at root level ---
    loose_files = []
    for entry in entries:
        full_path = os.path.join(volume_path, entry)
        if os.path.isfile(full_path):
            loose_files.append(entry)

    if loose_files:
        file_list = "\n".join(
            f"  - {f} (path: {os.path.join(volume_path, f)})"
            for f in sorted(loose_files)
        )
        errors.append(
            f"[LOOSE_FILES_IN_VOLUME] Found {len(loose_files)} file(s) directly "
            f"in the volume root. Only directories are allowed at the root level.\n"
            f"Each directory represents a bronze table.\n\n"
            f"Files to remove:\n{file_list}\n\n"
            f"Please remove these files or move them into an appropriate "
            f"subdirectory under '{volume_path}'."
        )

    # --- Check 2: No empty directories ---
    empty_dirs = []
    for entry in sorted(entries):
        full_path = os.path.join(volume_path, entry)
        if not os.path.isdir(full_path):
            continue
        # Skip hidden/system directories
        if entry.startswith(".") or entry.startswith("_"):
            continue
        # Check if directory has any visible files (not hidden/system)
        dir_contents = [
            f for f in os.listdir(full_path)
            if not f.startswith(".") and not f.startswith("_")
        ]
        if len(dir_contents) == 0:
            empty_dirs.append(entry)

    if empty_dirs:
        dir_list = "\n".join(
            f"  - {d}/ (path: {os.path.join(volume_path, d)})"
            for d in empty_dirs
        )
        errors.append(
            f"[EMPTY_DIRECTORIES] Found {len(empty_dirs)} empty directory(ies) "
            f"in the volume. Empty directories cannot produce bronze tables.\n\n"
            f"Directories to remove:\n{dir_list}\n\n"
            f"Please remove these empty directories or add data files to them."
        )

    # --- Raise all collected errors at once ---
    if errors:
        raise ValueError("\n\n" + "\n\n".join(errors))
