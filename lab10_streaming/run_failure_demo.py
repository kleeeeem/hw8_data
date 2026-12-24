from __future__ import annotations

import argparse
import csv
import json
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import IO

from kafka_utils import ensure_topics
from settings import (
    ANSWERS_CSV_FILE,
    DECISION_GROUP_ID,
    EXPECTED_BATCH_SIZE,
    ICEBERG_ANSWERS_NAMESPACE,
    ICEBERG_ANSWERS_TABLE,
    LAB_DIR,
    LOGS_DIR,
    PROCESSING_PAUSE_SECONDS,
    ICEBERG_NAMESPACE,
    ICEBERG_SILVER_TABLE,
    SELECTION_METRICS_FILE,
    SILVER_BATCH_FILE,
    VACANCIES_TOPIC,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the full pipeline and restart the decision service after 75 messages"
    )
    parser.add_argument("--stop-after", type=int, default=75)
    parser.add_argument("--restart-wait-seconds", type=int, default=120)
    parser.add_argument("--pause-seconds", type=float, default=PROCESSING_PAUSE_SECONDS)
    parser.add_argument("--timeout-seconds", type=int, default=1800)
    return parser.parse_args()


def run_checked(command: list[str], log_file: Path, timeout: int = 300) -> None:
    with log_file.open("w", encoding="utf-8") as output:
        completed = subprocess.run(
            command,
            cwd=LAB_DIR,
            stdout=output,
            stderr=subprocess.STDOUT,
            timeout=timeout,
            check=False,
        )
    if completed.returncode != 0:
        raise RuntimeError(
            f"Command failed with exit code {completed.returncode}; see {log_file}"
        )


def start_logged_process(
    command: list[str], log_file: Path
) -> tuple[subprocess.Popen[bytes], IO[str]]:
    output = log_file.open("w", encoding="utf-8")
    process = subprocess.Popen(
        command,
        cwd=LAB_DIR,
        stdout=output,
        stderr=subprocess.STDOUT,
    )
    return process, output


def read_progress(path: Path) -> dict[str, object] | None:
    if not path.is_file():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def wait_for_progress(
    process: subprocess.Popen[bytes],
    path: Path,
    count: int,
    timeout_seconds: int,
) -> dict[str, object]:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        progress = read_progress(path)
        if progress and int(progress["processed_in_this_process"]) >= count:
            return progress
        if process.poll() is not None:
            raise RuntimeError(
                f"Decision service exited before reaching {count} messages; "
                f"exit code={process.returncode}"
            )
        time.sleep(1)
    raise TimeoutError(f"Decision service did not reach {count} messages in time")


def wait_for_process(
    process: subprocess.Popen[bytes], timeout_seconds: int, name: str
) -> None:
    try:
        return_code = process.wait(timeout=timeout_seconds)
    except subprocess.TimeoutExpired as error:
        process.terminate()
        process.wait(timeout=10)
        raise TimeoutError(f"{name} did not finish in {timeout_seconds} seconds") from error
    if return_code != 0:
        raise RuntimeError(f"{name} exited with code {return_code}")


def load_input_count() -> int:
    with SILVER_BATCH_FILE.open(encoding="utf-8") as source:
        count = sum(1 for line in source if line.strip())
    return count


def measure_kafka_cli_lag(
    stage: str, log_dir: Path, group_id: str = DECISION_GROUP_ID
) -> int:
    command = [
        "docker",
        "compose",
        "-f",
        str(LAB_DIR / "docker-compose.yml"),
        "exec",
        "-T",
        "kafka",
        "/usr/bin/kafka-consumer-groups",
        "--bootstrap-server",
        "kafka:9092",
        "--describe",
        "--group",
        group_id,
    ]
    completed = subprocess.run(
        command,
        cwd=LAB_DIR,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    output = completed.stdout + completed.stderr
    (log_dir / f"lag_{stage}.log").write_text(output, encoding="utf-8")
    if completed.returncode != 0:
        raise RuntimeError(
            f"Kafka consumer group lag command failed at {stage}: {output.strip()}"
        )

    lines = [line.split() for line in completed.stdout.splitlines() if line.strip()]
    header = next((line for line in lines if "GROUP" in line and "LAG" in line), None)
    if header is None:
        raise RuntimeError(f"Kafka lag output has no GROUP/LAG columns: {output.strip()}")
    group_index = header.index("GROUP")
    topic_index = header.index("TOPIC")
    lag_index = header.index("LAG")
    matching_rows = [
        row
        for row in lines
        if len(row) > max(group_index, topic_index, lag_index)
        and row[group_index] == group_id
        and row[topic_index] == VACANCIES_TOPIC
    ]
    if not matching_rows:
        raise RuntimeError(
            f"Kafka lag output contains no row for {group_id}/{VACANCIES_TOPIC}: "
            f"{output.strip()}"
        )
    try:
        return sum(int(row[lag_index]) for row in matching_rows)
    except ValueError as error:
        raise RuntimeError(
            f"Kafka reported a non-numeric lag for {group_id}/{VACANCIES_TOPIC}: "
            f"{output.strip()}"
        ) from error


def append_lag_sample(log_dir: Path, stage: str, lag: int) -> None:
    sample_file = log_dir / "lag_samples.csv"
    write_header = not sample_file.exists()
    with sample_file.open("a", encoding="utf-8", newline="") as output:
        writer = csv.writer(output)
        if write_header:
            writer.writerow(["stage", "timestamp_utc", "group_id", "topic", "lag"])
        writer.writerow(
            [
                stage,
                datetime.now(timezone.utc).isoformat(timespec="seconds"),
                DECISION_GROUP_ID,
                VACANCIES_TOPIC,
                lag,
            ]
        )


def verify_answers(expected_count: int) -> dict[str, object]:
    with ANSWERS_CSV_FILE.open(encoding="utf-8-sig", newline="") as source:
        rows = list(csv.DictReader(source))
    ids = [int(row["vacancy_id"]) for row in rows]
    input_ids = set()
    with SILVER_BATCH_FILE.open(encoding="utf-8") as source:
        for line in source:
            if line.strip():
                input_ids.add(int(json.loads(line)["vacancy_id"]))
    answer_ids = set(ids)
    missing = sorted(input_ids.difference(answer_ids))
    extra = sorted(answer_ids.difference(input_ids))
    duplicate_count = len(ids) - len(answer_ids)
    if len(rows) != expected_count or missing or extra or duplicate_count:
        raise AssertionError(
            f"Answer integrity failed: rows={len(rows)}, missing={len(missing)}, "
            f"extra={len(extra)}, duplicates={duplicate_count}"
        )
    return {
        "answer_count": len(rows),
        "missing_count": len(missing),
        "extra_count": len(extra),
        "duplicate_count": duplicate_count,
        "answers_csv": str(ANSWERS_CSV_FILE),
    }


def write_report(metrics: dict[str, object], report_path: Path) -> None:
    failure = metrics["failure_test"]
    integrity = metrics["integrity"]
    report = f"""# Отчет: потоковая обработка вакансий

## Источник и подготовка

В качестве источника использована таблица `{metrics['source_table']}` из Iceberg-каталога ДЗ № 8, совпадающего с используемым каталогом ДЗ № 6. Вакансии сегмента Python отсортированы от новых к старым; при одинаковой дате использован `vacancy_id` по убыванию. После удаления вакансий с полностью одинаковым описанием осталось {metrics['eligible_after_dedup']} записей, в поток отправлено {metrics['input_count']} вакансий

## Архитектура и решение

Producer отправляет по одной JSON-вакансии в Kafka-топик `vacancies`. Decision Service читает его в consumer group `{DECISION_GROUP_ID}`, определяет грейд и формат работы простыми регулярными выражениями и публикует JSON-ответ в топик `answers`. Consumer записывает ответы в таблицу Iceberg `{metrics['answers_table']}` и выгружает CSV-файл `{Path(str(integrity['answers_csv'])).name}`

В качестве decision model использован локальный сервис `regex-service-v1`: он не требует GPU и подходит для компьютера с ограниченной памятью. Для грейда учитываются английские названия уровней и распространенные русские варианты со словообразовательными окончаниями; при отсутствии явного признака возвращается `unknown`. Формат работы выбирается из `офис`, `гибрид`, `удалённо`, `не указано`. Если указаны одновременно удаленная работа и офис, результат классифицируется как гибридный. LLM не использовалась, поэтому этап проверки длинных вакансий для модели пропущен, как разрешено для regex-варианта

В decision service добавлена обязательная пауза {metrics['pause_seconds']} секунда на каждую вакансию. Offset группы фиксируется только после подтвержденной отправки ответа в Kafka. Приемник собирает ответы по `vacancy_id`, устраняет возможные повторы и фиксирует offset после записи Iceberg и CSV

## Запуск, скорость и Kafka lag

Отправлено {metrics['input_count']} вакансий. Время обработки сервиса без времени намеренной остановки составило {metrics['active_processing_seconds']:.1f} секунды; средняя скорость активной обработки — {metrics['active_throughput_per_minute']:.1f} вакансий в минуту. Полный wall-clock интервал, включая остановку сервиса, составил {metrics['wall_clock_seconds']:.1f} секунды; сквозная скорость с учетом остановки — {metrics['wall_clock_throughput_per_minute']:.1f} вакансий в минуту

Lag измерялся штатной утилитой Kafka `kafka-consumer-groups` (аналог `kafka-consumer-groups.sh` в образе Confluent) по колонке `LAG`. Для группы `{DECISION_GROUP_ID}` он составил {metrics['lag_after_produce']} после отправки, {metrics['lag_after_stop']} после двухминутной остановки и {metrics['lag_after_restart']} после возобновления. После завершения обработки lag равен нулю; выводы команд и сводка сохранены рядом с журналами

## Проверка остановки и целостности

Decision Service был принудительно остановлен после {failure['stopped_after']} обработанных вакансий. Сервис не работал {failure['wait_seconds']} секунд, после чего был запущен снова с тем же consumer group ID. Вторая часть обработала оставшиеся сообщения, продолжив чтение с сохраненного Kafka offset

В Iceberg записано {integrity['answer_count']} ответов при {metrics['input_count']} отправленных вакансиях. Пропущенных идентификаторов: {integrity['missing_count']}; лишних: {integrity['extra_count']}; повторов по `vacancy_id`: {integrity['duplicate_count']}. Итоговая проверка идентификаторов пройдена

## Артефакты и ограничения

Схемы JSON находятся в `schemas/`, журналы обоих запусков сервиса и остальных компонентов — в `{metrics['run_log_dir']}`, выгрузка ответов — в `data/answers.csv`. Входной batch повторно создается локально скриптом `prepare_batch.py`; файлы с полными текстами вакансий не включаются в сдаваемый репозиторий. Регулярные выражения являются эвристикой: они выявляют явные слова и варианты написания, но не гарантируют правильный грейд, если вакансия описывает уровень только косвенно. Результаты следует трактовать как учебную автоматическую классификацию, а не как экспертную разметку
"""
    report_path.write_text(report, encoding="utf-8")


def main() -> None:
    args = parse_args()
    input_count = load_input_count()
    if input_count != EXPECTED_BATCH_SIZE:
        raise ValueError(
            f"Prepared batch has {input_count} rows; expected exactly {EXPECTED_BATCH_SIZE}"
        )
    if not 70 <= args.stop_after <= 80:
        raise ValueError("--stop-after must be between 70 and 80 for the required test")
    if args.restart_wait_seconds < 120:
        raise ValueError("--restart-wait-seconds must be at least 120 for the outage test")
    if args.pause_seconds < 1.0 or args.pause_seconds > 2.0:
        raise ValueError("--pause-seconds must be between 1 and 2")

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    run_log_dir = LOGS_DIR / run_id
    run_log_dir.mkdir(parents=True, exist_ok=False)
    started_at = time.monotonic()
    python = sys.executable

    producer_log = run_log_dir / "producer.log"
    model_first_log = run_log_dir / "decision_service_before_restart.log"
    model_second_log = run_log_dir / "decision_service_after_restart.log"
    sink_log = run_log_dir / "consumer.log"
    progress_dir = Path(tempfile.gettempdir()) / "hw10_streaming_progress"
    progress_dir.mkdir(parents=True, exist_ok=True)
    before_progress = progress_dir / f"{run_id}_before.json"
    after_progress = progress_dir / f"{run_id}_after.json"

    ensure_topics()

    sink_process, sink_output = start_logged_process(
        [
            python,
            str(LAB_DIR / "consumer.py"),
            "--batch-file",
            str(SILVER_BATCH_FILE),
            "--run-id",
            run_id,
            "--csv-file",
            str(ANSWERS_CSV_FILE),
        ],
        sink_log,
    )
    model_process: subprocess.Popen[bytes] | None = None
    model_output: IO[str] | None = None
    try:
        model_process, model_output = start_logged_process(
            [
                python,
                str(LAB_DIR / "decision_service.py"),
                "--pause-seconds",
                str(args.pause_seconds),
                "--hold-after",
                str(args.stop_after),
                "--run-id",
                run_id,
                "--progress-file",
                str(before_progress),
            ],
            model_first_log,
        )
        time.sleep(2)
        if model_process.poll() is not None:
            raise RuntimeError(
                f"Decision service exited during startup; exit code={model_process.returncode}"
            )
        run_checked(
            [
                python,
                str(LAB_DIR / "producer.py"),
                "--batch-file",
                str(SILVER_BATCH_FILE),
                "--run-id",
                run_id,
            ],
            producer_log,
        )
        wait_for_progress(model_process, before_progress, 1, 120)
        lag_after_produce = measure_kafka_cli_lag("after_produce", run_log_dir)
        append_lag_sample(run_log_dir, "after_produce", lag_after_produce)
        wait_for_progress(model_process, before_progress, args.stop_after, args.timeout_seconds)
        model_process.terminate()
        model_process.wait(timeout=10)
        model_output.close()
        model_output = None

        print(
            f"Decision service stopped after {args.stop_after} messages; "
            f"waiting {args.restart_wait_seconds} seconds",
            flush=True,
        )
        time.sleep(args.restart_wait_seconds)
        lag_after_stop = measure_kafka_cli_lag("after_stop", run_log_dir)
        append_lag_sample(run_log_dir, "after_stop", lag_after_stop)
        expected_remaining_lag = input_count - args.stop_after
        if lag_after_stop != expected_remaining_lag:
            raise AssertionError(
                f"Expected lag {expected_remaining_lag} after stopping at "
                f"{args.stop_after}, got {lag_after_stop}"
            )

        model_process, model_output = start_logged_process(
            [
                python,
                str(LAB_DIR / "decision_service.py"),
                "--pause-seconds",
                str(args.pause_seconds),
                "--run-id",
                run_id,
                "--progress-file",
                str(after_progress),
            ],
            model_second_log,
        )
        wait_for_process(model_process, args.timeout_seconds, "Resumed decision service")
        model_output.close()
        model_output = None
        wait_for_process(sink_process, args.timeout_seconds, "Iceberg sink")
        sink_output.close()

        lag_after_restart = measure_kafka_cli_lag("after_restart", run_log_dir)
        append_lag_sample(run_log_dir, "after_restart", lag_after_restart)
        if lag_after_restart != 0:
            raise AssertionError(
                f"Decision service completed but Kafka lag is {lag_after_restart}"
            )
        integrity = verify_answers(input_count)
        first_progress = read_progress(before_progress)
        second_progress = read_progress(after_progress)
        if first_progress is None or second_progress is None:
            raise RuntimeError("Decision service progress files are missing")
        first_processed = int(first_progress["processed_in_this_process"])
        second_processed = int(second_progress["processed_in_this_process"])
        if first_processed != args.stop_after:
            raise AssertionError(
                f"First service processed {first_processed}; expected {args.stop_after}"
            )
        if first_processed + second_processed != input_count:
            raise AssertionError(
                f"Service processed {first_processed + second_processed} messages "
                f"across both starts; expected {input_count}"
            )
        shutil.copyfile(before_progress, run_log_dir / "model_before_restart.json")
        shutil.copyfile(after_progress, run_log_dir / "model_after_restart.json")

        active_seconds = float(first_progress["active_processing_seconds"]) + float(
            second_progress["active_processing_seconds"]
        )
        wall_seconds = time.monotonic() - started_at
        active_rate = input_count / active_seconds * 60 if active_seconds else 0
        wall_rate = input_count / wall_seconds * 60 if wall_seconds else 0
        metrics: dict[str, object] = {
            "run_id": run_id,
            "source_table": f"{ICEBERG_NAMESPACE}.{ICEBERG_SILVER_TABLE}",
            "answers_table": f"{ICEBERG_ANSWERS_NAMESPACE}.{ICEBERG_ANSWERS_TABLE}",
            "input_count": input_count,
            "eligible_after_dedup": json.loads(
                SELECTION_METRICS_FILE.read_text(encoding="utf-8")
            )["eligible_after_dedup"],
            "pause_seconds": args.pause_seconds,
            "active_processing_seconds": active_seconds,
            "wall_clock_seconds": wall_seconds,
            "active_throughput_per_minute": active_rate,
            "wall_clock_throughput_per_minute": wall_rate,
            "lag_after_produce": lag_after_produce,
            "lag_after_stop": lag_after_stop,
            "lag_after_restart": lag_after_restart,
            "failure_test": {
                "stopped_after": first_processed,
                "wait_seconds": args.restart_wait_seconds,
                "resumed_processed": second_processed,
            },
            "integrity": integrity,
            "run_log_dir": str(run_log_dir.relative_to(LAB_DIR)),
        }
        metrics_file = run_log_dir / "metrics.json"
        metrics_file.write_text(
            json.dumps(metrics, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        (LAB_DIR / "metrics.json").write_text(
            json.dumps(metrics, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        write_report(metrics, LAB_DIR / "report.md")
        print(json.dumps(metrics, ensure_ascii=False, indent=2), flush=True)
    finally:
        if model_process is not None and model_process.poll() is None:
            model_process.terminate()
            model_process.wait(timeout=10)
        if model_output is not None and not model_output.closed:
            model_output.close()
        if sink_process.poll() is None:
            sink_process.terminate()
            sink_process.wait(timeout=10)
        if not sink_output.closed:
            sink_output.close()
        for progress_file in (before_progress, after_progress):
            if progress_file.exists():
                progress_file.unlink()


if __name__ == "__main__":
    main()
