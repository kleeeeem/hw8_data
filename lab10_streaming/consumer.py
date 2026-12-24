from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
from kafka import KafkaConsumer
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchTableError

from iceberg_storage import ensure_iceberg_output
from kafka_utils import ensure_topics
from settings import (
    ANSWERS_CSV_FILE,
    ANSWERS_TOPIC,
    HW8_OUTPUT_DIR,
    ICEBERG_ANSWERS_NAMESPACE,
    ICEBERG_ANSWERS_TABLE,
    KAFKA_BOOTSTRAP_SERVERS,
    SINK_GROUP_ID,
    SILVER_BATCH_FILE,
)


ANSWER_FIELDS = {"vacancy_id", "grade", "work_format", "model", "answered_at"}
ALLOWED_GRADES = {"junior", "middle", "senior", "lead", "unknown"}
ALLOWED_FORMATS = {"офис", "гибрид", "удалённо", "не указано"}
ANSWER_SCHEMA = pa.schema(
    [
        pa.field("vacancy_id", pa.int32(), nullable=False),
        pa.field("grade", pa.string(), nullable=False),
        pa.field("work_format", pa.string(), nullable=False),
        pa.field("model", pa.string(), nullable=False),
        pa.field("answered_at", pa.string(), nullable=False),
    ]
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Consume model answers into Iceberg")
    parser.add_argument("--group-id", default=SINK_GROUP_ID)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--batch-file", type=Path, default=SILVER_BATCH_FILE)
    parser.add_argument("--timeout-seconds", type=float, default=1800)
    parser.add_argument("--quiet-seconds", type=float, default=5)
    parser.add_argument("--csv-file", type=Path, default=ANSWERS_CSV_FILE)
    return parser.parse_args()


def expected_vacancy_ids(batch_path: Path) -> set[int]:
    if not batch_path.is_file():
        raise FileNotFoundError(f"Prepared batch not found: {batch_path}")
    ids: set[int] = set()
    with batch_path.open(encoding="utf-8") as source:
        for line_number, line in enumerate(source, start=1):
            if not line.strip():
                continue
            record = json.loads(line)
            vacancy_id = record.get("vacancy_id")
            if not isinstance(vacancy_id, int) or isinstance(vacancy_id, bool):
                raise ValueError(f"Batch row {line_number} must have an integer vacancy_id")
            if vacancy_id in ids:
                raise ValueError(f"Duplicate vacancy_id in prepared batch: {vacancy_id}")
            ids.add(vacancy_id)
    if not ids:
        raise ValueError("Prepared batch contains no vacancy IDs")
    return ids


def validate_answer(answer: Any) -> dict[str, Any]:
    if not isinstance(answer, dict) or set(answer) != ANSWER_FIELDS:
        raise ValueError(f"Answer message must contain exactly: {sorted(ANSWER_FIELDS)}")
    if not isinstance(answer["vacancy_id"], int) or isinstance(answer["vacancy_id"], bool):
        raise ValueError("Answer vacancy_id must be an integer")
    if answer["grade"] not in ALLOWED_GRADES:
        raise ValueError(f"Invalid grade value: {answer['grade']!r}")
    if answer["work_format"] not in ALLOWED_FORMATS:
        raise ValueError(f"Invalid work_format value: {answer['work_format']!r}")
    for field in ("model", "answered_at"):
        if not isinstance(answer[field], str) or not answer[field]:
            raise ValueError(f"Answer field {field} must be a non-empty string")
    return answer


def write_answers(rows: list[dict[str, Any]], csv_file: Path) -> None:
    frame = pd.DataFrame(rows, columns=ANSWER_SCHEMA.names).sort_values(
        "vacancy_id", kind="stable"
    )
    csv_file.parent.mkdir(parents=True, exist_ok=True)
    frame.to_csv(csv_file, index=False, encoding="utf-8-sig")

    original_directory = Path.cwd()
    try:
        ensure_iceberg_output()
        os.chdir(HW8_OUTPUT_DIR)
        catalog = load_catalog(
            "local",
            type="sql",
            uri="sqlite:///catalog.db",
            warehouse="warehouse",
        )
        if (ICEBERG_ANSWERS_NAMESPACE,) not in catalog.list_namespaces():
            catalog.create_namespace(ICEBERG_ANSWERS_NAMESPACE)
        identifier = f"{ICEBERG_ANSWERS_NAMESPACE}.{ICEBERG_ANSWERS_TABLE}"
        arrow_table = pa.Table.from_pandas(
            frame,
            schema=ANSWER_SCHEMA,
            preserve_index=False,
            safe=True,
        )
        try:
            table = catalog.load_table(identifier)
        except NoSuchTableError:
            table = catalog.create_table(
                identifier=identifier,
                schema=ANSWER_SCHEMA,
                properties={"format-version": "2"},
            )
            table.append(arrow_table)
        else:
            table.overwrite(arrow_table)

        stored_count = table.scan().to_arrow().num_rows
        if stored_count != len(rows):
            raise AssertionError(
                f"Iceberg contains {stored_count} answers; expected {len(rows)}"
            )
    finally:
        os.chdir(original_directory)


def main() -> None:
    args = parse_args()
    expected_ids = expected_vacancy_ids(args.batch_file)
    ensure_topics()
    consumer = KafkaConsumer(
        ANSWERS_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=args.group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_records=50,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        key_deserializer=lambda value: value.decode("utf-8") if value else None,
    )
    started = time.monotonic()
    last_message_at = started
    answers: dict[int, dict[str, Any]] = {}
    received_messages = 0
    print(
        f"Waiting for {len(expected_ids)} distinct answers in {ANSWERS_TOPIC}",
        flush=True,
    )

    try:
        while True:
            if time.monotonic() - started > args.timeout_seconds:
                missing = sorted(expected_ids.difference(answers))
                raise TimeoutError(
                    f"Timed out with {len(answers)}/{len(expected_ids)} distinct answers; "
                    f"missing IDs: {missing[:10]}"
                )

            records = consumer.poll(timeout_ms=1000, max_records=50)
            if not records:
                if (
                    answers.keys() >= expected_ids
                    and time.monotonic() - last_message_at >= args.quiet_seconds
                ):
                    break
                continue

            for partition_records in records.values():
                for record in partition_records:
                    message_run_id = next(
                        (
                            value.decode("utf-8")
                            for key, value in (record.headers or [])
                            if key == "run_id" and value is not None
                        ),
                        None,
                    )
                    if message_run_id != args.run_id:
                        continue

                    answer = validate_answer(record.value)
                    vacancy_id = answer["vacancy_id"]
                    if vacancy_id not in expected_ids:
                        raise ValueError(f"Unexpected answer vacancy_id: {vacancy_id}")
                    answers[vacancy_id] = answer
                    received_messages += 1
                    last_message_at = time.monotonic()
                    print(
                        f"received={received_messages} distinct={len(answers)}/"
                        f"{len(expected_ids)} vacancy_id={vacancy_id}",
                        flush=True,
                    )

        missing_ids = expected_ids.difference(answers)
        duplicate_messages = received_messages - len(answers)
        if missing_ids:
            raise AssertionError(f"Missing answers for vacancy IDs: {sorted(missing_ids)}")
        rows = [answers[vacancy_id] for vacancy_id in sorted(expected_ids)]
        write_answers(rows, args.csv_file)
        consumer.commit()
        print(
            json.dumps(
                {
                    "expected_count": len(expected_ids),
                    "distinct_answers": len(answers),
                    "duplicate_messages_deduplicated": duplicate_messages,
                    "run_id": args.run_id,
                    "csv_file": str(args.csv_file),
                    "iceberg_table": (
                        f"{ICEBERG_ANSWERS_NAMESPACE}.{ICEBERG_ANSWERS_TABLE}"
                    ),
                    "complete": True,
                },
                ensure_ascii=False,
            ),
            flush=True,
        )
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
