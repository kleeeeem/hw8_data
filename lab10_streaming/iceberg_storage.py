from __future__ import annotations

import zipfile
from pathlib import Path, PurePosixPath

from settings import HW8_OUTPUT_DIR, PROJECT_ROOT


def ensure_iceberg_output(
    archive_path: Path | None = None,
    output_dir: Path | None = None,
) -> None:
    target_dir = output_dir or HW8_OUTPUT_DIR
    source_archive = archive_path or PROJECT_ROOT / "hw8_output_tables.zip"
    catalog_db = target_dir / "catalog.db"
    if catalog_db.is_file():
        return

    if not source_archive.is_file():
        raise FileNotFoundError(
            f"Iceberg catalog was not found at {catalog_db}, and its archive is missing: "
            f"{source_archive}"
        )
    if target_dir.exists() and any(target_dir.iterdir()):
        raise FileNotFoundError(
            f"Catalog is missing from non-empty output directory {target_dir}; "
            "restore it manually to avoid overwriting existing files."
        )

    output_root = target_dir.resolve()
    with zipfile.ZipFile(source_archive) as archive:
        for member in archive.infolist():
            path = PurePosixPath(member.filename.replace("\\", "/"))
            if (
                path.is_absolute()
                or not path.parts
                or any(part in {"", ".", ".."} for part in path.parts)
                or ":" in path.parts[0]
            ):
                raise ValueError(f"Unsafe path in Iceberg archive: {member.filename}")
            target = (target_dir / Path(*path.parts)).resolve()
            if not target.is_relative_to(output_root):
                raise ValueError(f"Unsafe path in Iceberg archive: {member.filename}")

        target_dir.mkdir(parents=True, exist_ok=True)
        archive.extractall(target_dir)

    if not catalog_db.is_file():
        raise FileNotFoundError(
            f"Archive extraction completed but catalog.db is missing: {catalog_db}"
        )
