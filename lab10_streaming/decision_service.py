from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from kafka import KafkaConsumer, KafkaProducer

from decision_logic import classify_grade, classify_work_format
from kafka_utils import ensure_topics
from settings import (
    ANSWERS_TOPIC,
    DECISION_GROUP_ID,
    KAFKA_BOOTSTRAP_SERVERS,
    MODEL_NAME,
    PROCESSING_PAUSE_SECONDS,
    VACANCIES_TOPIC,
)


def iso_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Classify Kafka vacancies with regex rules")
    parser.add_argument("--group-id", default=DECISION_GROUP_ID)
    parser.add_argument("--pause-seconds", type=float, default=PROCESSING_PAUSE_SECONDS)
    parser.add_argument("--idle-timeout-seconds", type=float, default=20.0)
    parser.add_argument("--hold-after", type=int)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--progress-file", type=Path, required=True)
    return parser.parse_args()


def write_progress(
    path: Path,
    processed: int,
    processing_seconds: float,
    last_vacancy_id: int | None,
    group_lag: int,
    started_at: str,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    progress: dict[str, Any] = {
        "started_at": started_at,
        "updated_at": iso_now(),
        "processed_in_this_process": processed,
        "last_vacancy_id": last_vacancy_id,
        "active_processing_seconds": round(processing_seconds, 3),
        "group_lag": group_lag,
    }
    path.write_text(json.dumps(progress, ensure_ascii=False, indent=2), encoding="utf-8")


def current_lag(consumer: KafkaConsumer) -> int:
    partitions = consumer.assignment()
    if not partitions:
        return 0
    ends = consumer.end_offsets(partitions)
    lag = 0
    for partition in partitions:
        committed = consumer.committed(partition)
        committed_offset = committed if committed is not None else 0
        lag += max(0, ends[partition] - committed_offset)
    return lag


def main() -> None:
    args = parse_args()
    if args.pause_seconds < 1.0 or args.pause_seconds > 2.0:
        raise ValueError("--pause-seconds must be between 1 and 2 for the required regex variant")
    if args.idle_timeout_seconds <= 0:
        raise ValueError("--idle-timeout-seconds must be positive")

    ensure_topics()
    consumer = KafkaConsumer(
        VACANCIES_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=args.group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_records=1,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        key_deserializer=lambda value: value.decode("utf-8") if value else None,
    )
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        acks="all",
        retries=10,
        max_in_flight_requests_per_connection=1,
        key_serializer=lambda value: str(value).encode("utf-8"),
        value_serializer=lambda value: json.dumps(
            value, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8"),
    )

    started_at = iso_now()
    process_started = time.monotonic()
    last_message_at = process_started
    processed = 0
    processing_seconds = 0.0
    last_vacancy_id: int | None = None
    args.progress_file.parent.mkdir(parents=True, exist_ok=True)
    args.progress_file.write_text(
        json.dumps(
            {
                "started_at": started_at,
                "updated_at": started_at,
                "processed_in_this_process": 0,
                "last_vacancy_id": None,
                "active_processing_seconds": 0,
                "group_lag": None,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    print(f"Consumer group: {args.group_id}", flush=True)

    try:
        while True:
            records = consumer.poll(timeout_ms=1000, max_records=1)
            if not records:
                if time.monotonic() - last_message_at >= args.idle_timeout_seconds:
                    break
                continue

            for partition_records in records.values():
                for record in partition_records:
                    item_started = time.monotonic()
                    message_run_id = next(
                        (
                            value.decode("utf-8")
                            for key, value in (record.headers or [])
                            if key == "run_id" and value is not None
                        ),
                        None,
                    )
                    if message_run_id != args.run_id:
                        consumer.commit()
                        print(
                            f"skipped message from another run: {message_run_id!r}",
                            flush=True,
                        )
                        last_message_at = time.monotonic()
                        continue

                    vacancy = record.value
                    vacancy_id = vacancy.get("vacancy_id")
                    name = vacancy.get("name")
                    description = vacancy.get("description")
                    if not isinstance(vacancy_id, int) or isinstance(vacancy_id, bool):
                        raise ValueError("Kafka vacancy message must have an integer vacancy_id")
                    if not isinstance(name, str) or not isinstance(description, str):
                        raise ValueError("Kafka vacancy message must include string name and description")

                    text = f"{name}\n{description}"
                    answer = {
                        "vacancy_id": vacancy_id,
                        "grade": classify_grade(text),
                        "work_format": classify_work_format(text),
                        "model": MODEL_NAME,
                        "answered_at": iso_now(),
                    }
                    time.sleep(args.pause_seconds)
                    producer.send(
                        ANSWERS_TOPIC,
                        key=vacancy_id,
                        value=answer,
                        headers=[("run_id", args.run_id.encode("utf-8"))],
                    ).get(timeout=30)
                    consumer.commit()

                    item_elapsed = time.monotonic() - item_started
                    processing_seconds += item_elapsed
                    processed += 1
                    last_vacancy_id = vacancy_id
                    last_message_at = time.monotonic()
                    lag = current_lag(consumer)
                    write_progress(
                        args.progress_file,
                        processed,
                        processing_seconds,
                        last_vacancy_id,
                        lag,
                        started_at,
                    )
                    print(
                        f"processed={processed} vacancy_id={vacancy_id} "
                        f"grade={answer['grade']} work_format={answer['work_format']} "
                        f"group_lag={lag}",
                        flush=True,
                    )
                    if args.hold_after is not None and processed >= args.hold_after:
                        print(
                            f"holding after exactly {processed} messages for the restart test",
                            flush=True,
                        )
                        while True:
                            time.sleep(1)
    finally:
        producer.close(timeout=30)
        consumer.close()

    print(
        json.dumps(
            {
                "processed_in_this_process": processed,
                "active_processing_seconds": round(processing_seconds, 3),
                "run_id": args.run_id,
                "idle_exit": True,
            },
            ensure_ascii=False,
        ),
        flush=True,
    )


if __name__ == "__main__":
    main()
