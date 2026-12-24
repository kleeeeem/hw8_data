from __future__ import annotations

import time
from typing import Any

from kafka import KafkaConsumer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from settings import (
    ANSWERS_TOPIC,
    KAFKA_BOOTSTRAP_SERVERS,
    VACANCIES_TOPIC,
)


def ensure_topics(timeout_seconds: int = 120) -> None:
    deadline = time.monotonic() + timeout_seconds
    last_error: Exception | None = None

    while time.monotonic() < deadline:
        admin: KafkaAdminClient | None = None
        try:
            admin = KafkaAdminClient(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                client_id="lab10-topic-setup",
                request_timeout_ms=10_000,
                api_version_auto_timeout_ms=10_000,
            )
            existing = set(admin.list_topics())
            missing = [
                NewTopic(name=topic, num_partitions=1, replication_factor=1)
                for topic in (VACANCIES_TOPIC, ANSWERS_TOPIC)
                if topic not in existing
            ]
            if missing:
                futures = admin.create_topics(missing, validate_only=False)
                for topic, future in futures.items():
                    try:
                        future.result(timeout=15)
                    except TopicAlreadyExistsError:
                        pass
                    except Exception:
                        if topic not in admin.list_topics():
                            raise
            return
        except Exception as error:
            last_error = error
            time.sleep(2)
        finally:
            if admin is not None:
                admin.close()

    raise TimeoutError(
        f"Kafka did not become ready at {KAFKA_BOOTSTRAP_SERVERS}: {last_error}"
    )


def measure_group_lag(topic: str, group_id: str) -> dict[str, Any]:
    consumer = KafkaConsumer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=group_id,
        enable_auto_commit=False,
        request_timeout_ms=10_000,
        api_version_auto_timeout_ms=10_000,
    )
    try:
        partition_ids = consumer.partitions_for_topic(topic)
        if not partition_ids:
            raise RuntimeError(f"Kafka topic does not exist or has no partitions: {topic}")
        partitions = [TopicPartition(topic, partition) for partition in partition_ids]
        consumer.assign(partitions)
        end_offsets = consumer.end_offsets(partitions)
        committed_offsets = {
            partition: consumer.committed(partition) for partition in partitions
        }
        details = []
        total_lag = 0
        for partition in partitions:
            committed = committed_offsets[partition]
            committed_offset = committed if committed is not None else 0
            end_offset = end_offsets[partition]
            lag = max(0, end_offset - committed_offset)
            total_lag += lag
            details.append(
                {
                    "partition": partition.partition,
                    "end_offset": end_offset,
                    "committed_offset": committed_offset,
                    "lag": lag,
                }
            )
        return {"topic": topic, "group_id": group_id, "lag": total_lag, "partitions": details}
    finally:
        consumer.close()
