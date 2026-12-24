from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from kafka import KafkaProducer

from kafka_utils import ensure_topics
from settings import KAFKA_BOOTSTRAP_SERVERS, SILVER_BATCH_FILE, VACANCIES_TOPIC


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Publish selected vacancies to Kafka")
    parser.add_argument("--batch-file", type=Path, default=SILVER_BATCH_FILE)
    parser.add_argument("--limit", type=int, default=150)
    parser.add_argument("--run-id", required=True)
    return parser.parse_args()


def load_batch(path: Path, limit: int) -> list[dict[str, Any]]:
    if limit < 1:
        raise ValueError("--limit must be positive")
    if not path.is_file():
        raise FileNotFoundError(f"Prepared batch not found: {path}")

    vacancies = []
    with path.open(encoding="utf-8") as source:
        for line_number, line in enumerate(source, start=1):
            if not line.strip():
                continue
            vacancy = json.loads(line)
            required = {"vacancy_id", "name", "description"}
            if not required.issubset(vacancy):
                raise ValueError(
                    f"Batch row {line_number} is missing fields: "
                    f"{sorted(required.difference(vacancy))}"
                )
            if isinstance(vacancy["vacancy_id"], bool) or not isinstance(
                vacancy["vacancy_id"], int
            ):
                raise ValueError(f"Batch row {line_number} vacancy_id must be an integer")
            vacancies.append(vacancy)
            if len(vacancies) == limit:
                break

    if len(vacancies) < limit:
        raise ValueError(f"Batch contains {len(vacancies)} rows; at least {limit} required")
    ids = [row["vacancy_id"] for row in vacancies]
    if len(ids) != len(set(ids)):
        raise ValueError("Prepared batch contains duplicate vacancy_id values")
    return vacancies


def main() -> None:
    args = parse_args()
    vacancies = load_batch(args.batch_file, args.limit)
    ensure_topics()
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
    started = time.monotonic()
    try:
        for index, vacancy in enumerate(vacancies, start=1):
            message = {
                "vacancy_id": vacancy["vacancy_id"],
                "name": vacancy["name"],
                "description": vacancy["description"],
                "sent_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            }
            producer.send(
                VACANCIES_TOPIC,
                key=message["vacancy_id"],
                value=message,
                headers=[("run_id", args.run_id.encode("utf-8"))],
            ).get(timeout=30)
            print(
                f"sent={index}/{len(vacancies)} vacancy_id={message['vacancy_id']}",
                flush=True,
            )
        producer.flush(timeout=30)
    finally:
        producer.close(timeout=30)

    elapsed = time.monotonic() - started
    print(
        json.dumps(
            {
                "sent_count": len(vacancies),
                "elapsed_seconds": round(elapsed, 3),
                "topic": VACANCIES_TOPIC,
                "run_id": args.run_id,
            },
            ensure_ascii=False,
        ),
        flush=True,
    )


if __name__ == "__main__":
    main()
