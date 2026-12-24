from __future__ import annotations

import unittest
import tempfile
import zipfile
from pathlib import Path

import pandas as pd

from consumer import validate_answer
from decision_logic import classify_grade, classify_work_format
from iceberg_storage import ensure_iceberg_output
from prepare_batch import select_vacancies


class DecisionLogicTests(unittest.TestCase):
    def test_grade_rules_cover_russian_forms_and_unknown(self) -> None:
        self.assertEqual(classify_grade("Ищем младшего Python-разработчика"), "junior")
        self.assertEqual(classify_grade("Уверенный Python developer"), "middle")
        self.assertEqual(classify_grade("Сеньор-разработчик"), "senior")
        self.assertEqual(classify_grade("Нужен тимлид команды"), "lead")
        self.assertEqual(classify_grade("Python developer"), "unknown")

    def test_work_format_combines_remote_and_office_as_hybrid(self) -> None:
        self.assertEqual(classify_work_format("Удаленная работа"), "удалённо")
        self.assertEqual(classify_work_format("Гибридный формат"), "гибрид")
        self.assertEqual(classify_work_format("Офис в центре"), "офис")
        self.assertEqual(
            classify_work_format("Можно работать из дома, иногда посещать офис"),
            "гибрид",
        )
        self.assertEqual(classify_work_format("Формат не описан"), "не указано")


class BatchSelectionTests(unittest.TestCase):
    def test_sorts_before_deduplicating_identical_descriptions(self) -> None:
        silver = pd.DataFrame(
            [
                {
                    "vacancy_id": "11",
                    "name": "Python developer",
                    "description": "same",
                    "published_at": "2024-01-01",
                },
                {
                    "vacancy_id": "12",
                    "name": "Python developer",
                    "description": "same",
                    "published_at": "2024-01-01",
                },
                {
                    "vacancy_id": "10",
                    "name": "Python developer",
                    "description": "older",
                    "published_at": "2023-12-31",
                },
            ]
        )

        selected = select_vacancies(silver, limit=2)

        self.assertEqual(selected["vacancy_id"].tolist(), [12, 10])

    def test_fails_when_deduplicated_source_is_too_small(self) -> None:
        silver = pd.DataFrame(
            [
                {
                    "vacancy_id": "1",
                    "name": "Python developer",
                    "description": "only row",
                    "published_at": "2024-01-01",
                }
            ]
        )
        with self.assertRaisesRegex(ValueError, "at least 2 are required"):
            select_vacancies(silver, limit=2)


class AnswerSchemaTests(unittest.TestCase):
    def test_rejects_non_contract_output_values(self) -> None:
        valid = {
            "vacancy_id": 1,
            "grade": "unknown",
            "work_format": "не указано",
            "model": "regex-service-v1",
            "answered_at": "2026-12-20T20:00:00+00:00",
        }
        self.assertEqual(validate_answer(valid), valid)

        invalid = dict(valid, grade="intern")
        with self.assertRaisesRegex(ValueError, "Invalid grade"):
            validate_answer(invalid)


class IcebergArchiveTests(unittest.TestCase):
    def test_rejects_archive_path_traversal(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            archive_path = root / "tables.zip"
            output_dir = root / "hw8_output"
            with zipfile.ZipFile(archive_path, "w") as archive:
                archive.writestr("../outside.txt", "not allowed")

            with self.assertRaisesRegex(ValueError, "Unsafe path"):
                ensure_iceberg_output(archive_path, output_dir)

    def test_restores_catalog_from_archive_without_overwriting_existing_data(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            archive_path = root / "tables.zip"
            output_dir = root / "hw8_output"
            with zipfile.ZipFile(archive_path, "w") as archive:
                archive.writestr("catalog.db", "catalog")
                archive.writestr("warehouse/hw8.db/silver/metadata.json", "table")

            ensure_iceberg_output(archive_path, output_dir)

            self.assertEqual((output_dir / "catalog.db").read_text(), "catalog")
            self.assertTrue(
                (output_dir / "warehouse/hw8.db/silver/metadata.json").is_file()
            )


if __name__ == "__main__":
    unittest.main()
