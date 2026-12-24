from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
from pyiceberg.catalog import load_catalog

from iceberg_storage import ensure_iceberg_output
from settings import (
    DATA_DIR,
    EXPECTED_BATCH_SIZE,
    HW8_OUTPUT_DIR,
    ICEBERG_NAMESPACE,
    ICEBERG_SILVER_TABLE,
    SELECTED_CSV_FILE,
    SELECTION_METRICS_FILE,
    SILVER_BATCH_FILE,
)


def ordered_unique_python_vacancies(silver: pd.DataFrame) -> pd.DataFrame:
    required = {"vacancy_id", "name", "description", "published_at"}
    missing = required.difference(silver.columns)
    if missing:
        raise ValueError(f"Silver table is missing required columns: {sorted(missing)}")

    selected = silver.copy()
    selected["vacancy_id_num"] = pd.to_numeric(selected["vacancy_id"], errors="coerce")
    selected["published_at"] = pd.to_datetime(selected["published_at"], errors="coerce")
    selected["description"] = selected["description"].fillna("").astype(str)
    selected["name"] = selected["name"].fillna("").astype(str)

    selected = selected[
        selected["vacancy_id_num"].notna()
        & selected["published_at"].notna()
        & selected["name"].str.contains("python", case=False, na=False)
    ]
    selected = selected.sort_values(
        ["published_at", "vacancy_id_num"],
        ascending=[False, False],
        kind="stable",
    )
    return selected.drop_duplicates(subset=["description"], keep="first")


def select_vacancies(
    silver: pd.DataFrame, limit: int = EXPECTED_BATCH_SIZE
) -> pd.DataFrame:
    selected = ordered_unique_python_vacancies(silver)

    if len(selected) < limit:
        raise ValueError(
            f"Only {len(selected)} distinct-description Python vacancies remain; "
            f"at least {limit} are required."
        )

    selected = selected.head(limit).copy()
    selected["vacancy_id"] = selected["vacancy_id_num"].astype("int64")
    if selected["vacancy_id"].duplicated().any():
        raise ValueError("The selected Silver batch contains duplicate vacancy_id values.")
    if (selected["vacancy_id"] > 2_147_483_647).any():
        raise ValueError("A vacancy_id does not fit the required Kafka int32 field.")
    return selected[["vacancy_id", "name", "description", "published_at"]]


def load_silver() -> pd.DataFrame:
    ensure_iceberg_output()
    original_directory = Path.cwd()
    try:
        os.chdir(HW8_OUTPUT_DIR)
        catalog = load_catalog(
            "local",
            type="sql",
            uri="sqlite:///catalog.db",
            warehouse="warehouse",
        )
        table = catalog.load_table(f"{ICEBERG_NAMESPACE}.{ICEBERG_SILVER_TABLE}")
        return table.scan().to_arrow().to_pandas()
    finally:
        os.chdir(original_directory)


def write_batch(batch: pd.DataFrame) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    rows = []
    for row in batch.itertuples(index=False):
        rows.append(
            {
                "vacancy_id": int(row.vacancy_id),
                "name": row.name,
                "description": row.description,
            }
        )

    with SILVER_BATCH_FILE.open("w", encoding="utf-8", newline="\n") as output:
        for row in rows:
            output.write(json.dumps(row, ensure_ascii=False) + "\n")
    batch[["vacancy_id", "name", "description"]].to_csv(
        SELECTED_CSV_FILE,
        index=False,
        encoding="utf-8-sig",
    )


def main() -> None:
    silver = load_silver()
    eligible_count = int(
        silver["name"].fillna("").str.contains("python", case=False, na=False).sum()
    )
    unique_count = len(ordered_unique_python_vacancies(silver))
    selected = select_vacancies(silver)
    write_batch(selected)
    SELECTION_METRICS_FILE.write_text(
        json.dumps(
            {
                "silver_rows": len(silver),
                "python_title_rows": eligible_count,
                "eligible_after_dedup": unique_count,
                "sent_count": len(selected),
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    print(f"Silver rows: {len(silver)}")
    print(f"Python-title rows before description deduplication: {eligible_count}")
    print(f"Rows after description deduplication: {unique_count}")
    print(f"Selected rows: {len(selected)}")
    print(f"First published_at: {selected['published_at'].iloc[0].isoformat()}")
    print(f"Last published_at: {selected['published_at'].iloc[-1].isoformat()}")
    print(f"Batch JSONL: {SILVER_BATCH_FILE}")
    print(f"Selected CSV: {SELECTED_CSV_FILE}")


if __name__ == "__main__":
    main()
