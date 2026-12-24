from __future__ import annotations

import os
from pathlib import Path


LAB_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = LAB_DIR.parent
HW8_OUTPUT_DIR = PROJECT_ROOT / "hw8_output"
DATA_DIR = LAB_DIR / "data"
LOGS_DIR = LAB_DIR / "logs"
SCHEMA_DIR = LAB_DIR / "schemas"

ICEBERG_NAMESPACE = os.environ.get("ICEBERG_NAMESPACE", "hw8")
ICEBERG_SILVER_TABLE = os.environ.get("ICEBERG_SILVER_TABLE", "silver")
ICEBERG_ANSWERS_NAMESPACE = os.environ.get("ICEBERG_ANSWERS_NAMESPACE", "hw10")
ICEBERG_ANSWERS_TABLE = os.environ.get("ICEBERG_ANSWERS_TABLE", "answers")

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
VACANCIES_TOPIC = "vacancies"
ANSWERS_TOPIC = "answers"
DECISION_GROUP_ID = "lab10-decision-service"
SINK_GROUP_ID = "lab10-iceberg-sink"

EXPECTED_BATCH_SIZE = 150
MODEL_NAME = "regex-service-v1"
PROCESSING_PAUSE_SECONDS = 1.0
SILVER_BATCH_FILE = DATA_DIR / "vacancies.jsonl"
SELECTED_CSV_FILE = DATA_DIR / "selected_vacancies.csv"
SELECTION_METRICS_FILE = DATA_DIR / "selection_metrics.json"
ANSWERS_CSV_FILE = DATA_DIR / "answers.csv"
