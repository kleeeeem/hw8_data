from __future__ import annotations

import argparse
import json
import os
import sys
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import HashingTF, RegexTokenizer
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    StringType,
    StructField,
    StructType,
)

from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.partitioning import PartitionField, PartitionSpec


NAMESPACE = "hw8"
PYTHON_PATTERN = "python"
WITHHOLDING_RATE = 0.13
MIN_SALARY = 10_000.0
MAX_SALARY = 2_000_000.0
QUALITY_CHECK_LABELS = {
    "required_id_and_title": "Обязательные поля",
    "valid_publication_date": "Корректность даты публикации",
    "not_published_in_future": "Дата не из будущего",
    "salary_range_10000_to_2000000": "Зарплата в допустимом диапазоне",
    "supported_salary_currency": "Поддерживаемая валюта",
    "salary_gross_flag_present": "Наличие признака gross",
    "valid_skills_json": "Корректность списка навыков",
    "ordered_salary_bounds": "Порядок границ зарплаты",
    "unique_vacancy_id": "Уникальность идентификатора",
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the HW8 Iceberg pipeline")
    parser.add_argument("--archive", type=Path, help="ZIP archive with vacancy JSON files")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path(__file__).resolve().parent / "hw8_output",
        help="New folder for the SQLite catalog, Iceberg tables, and report",
    )
    return parser.parse_args()


def find_archive(explicit_path: Path | None) -> Path:
    if explicit_path:
        archive = explicit_path.resolve()
        if not archive.is_file():
            raise FileNotFoundError(f"Dataset archive not found: {archive}")
        return archive

    candidates = sorted(Path(__file__).resolve().parent.glob("hh*.zip"))
    if len(candidates) != 1:
        raise FileNotFoundError(
            "Pass --archive explicitly; expected exactly one hh*.zip beside the script."
        )
    return candidates[0]


def as_raw_string(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    if isinstance(value, bool):
        return str(value).lower()
    return str(value)


def read_archive(archive: Path) -> tuple[list[str], list[tuple[str | None, ...]]]:
    records: list[dict[str, str | None]] = []
    with zipfile.ZipFile(archive) as source:
        for info in source.infolist():
            if info.is_dir() or not info.filename.lower().endswith(".json"):
                continue
            record = json.loads(source.read(info))
            if not isinstance(record, dict):
                raise ValueError(f"Expected a JSON object in {info.filename}")
            records.append({key: as_raw_string(value) for key, value in record.items()})

    if not records:
        raise ValueError(f"No JSON vacancy records found in {archive}")

    columns = sorted({key for record in records for key in record})
    required = {"vacancy_id", "name", "published_at", "salary", "key_skills", "description"}
    missing = required.difference(columns)
    if missing:
        raise ValueError(f"Dataset is missing required source fields: {sorted(missing)}")

    rows = [tuple(record.get(column) for column in columns) for record in records]
    return columns, rows


def to_arrow(dataframe: DataFrame, schema: pa.Schema | None = None) -> pa.Table:
    return pa.Table.from_pandas(
        dataframe.toPandas(),
        schema=schema,
        preserve_index=False,
        safe=False,
    )


def create_catalog(output_dir: Path):
    warehouse = output_dir / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    catalog_db = (output_dir / "catalog.db").resolve().as_posix()
    catalog = load_catalog(
        "local",
        type="sql",
        uri=f"sqlite:///{catalog_db}",
        warehouse="warehouse",
    )
    namespaces = catalog.list_namespaces()
    if (NAMESPACE,) not in namespaces:
        catalog.create_namespace(NAMESPACE)
    return catalog


def write_iceberg_table(
    catalog,
    table_name: str,
    data: pa.Table,
    partition_spec: PartitionSpec | None = None,
    overwrite: bool = False,
):
    identifier = f"{NAMESPACE}.{table_name}"
    try:
        table = catalog.load_table(identifier)
    except NoSuchTableError:
        table = catalog.create_table(
            identifier=identifier,
            schema=data.schema,
            properties={"format-version": "2"},
        )
        if partition_spec is not None:
            table.update_spec().add_identity("month").commit()
        table.append(data)
        return table

    if not overwrite:
        raise FileExistsError(f"Iceberg table already exists: {identifier}")
    table.overwrite(data)
    return table


def build_silver(
    bronze: DataFrame,
) -> tuple[DataFrame, list[tuple[str, int, str]]]:
    salary_schema = StructType(
        [
            StructField("from", StringType(), True),
            StructField("to", StringType(), True),
            StructField("gross", StringType(), True),
            StructField("currency", StringType(), True),
        ]
    )
    area_schema = StructType([StructField("name", StringType(), True)])
    skills_schema = ArrayType(StringType(), True)

    parsed = (
        bronze.withColumn("salary_data", F.from_json("salary", salary_schema))
        .withColumn("area_data", F.from_json("area", area_schema))
        .withColumn("parsed_skills", F.from_json("key_skills", skills_schema))
        .withColumn(
            "published_at",
            F.to_timestamp(
                F.from_unixtime(F.col("published_at").cast("double") / F.lit(1000.0))
            ),
        )
        .withColumn("salary_from", F.col("salary_data.from").cast("double"))
        .withColumn("salary_to", F.col("salary_data.to").cast("double"))
        .withColumn("currency", F.upper(F.col("salary_data.currency")))
        .withColumn("gross", F.lower(F.col("salary_data.gross")) == F.lit("true"))
        .withColumn(
            "salary_gross",
            F.when(
                F.col("salary_from").isNotNull() & F.col("salary_to").isNotNull(),
                (F.col("salary_from") + F.col("salary_to")) / F.lit(2.0),
            ).otherwise(F.coalesce("salary_from", "salary_to")),
        )
        .withColumn(
            "salary_net_candidate",
            F.when(
                F.col("currency").isin("RUR", "RUB") & F.col("gross").isNotNull(),
                F.when(
                    F.col("gross"),
                    F.col("salary_gross") * F.lit(1.0 - WITHHOLDING_RATE),
                ).otherwise(F.col("salary_gross")),
            ),
        )
        .withColumn(
            "salary_net",
            F.when(
                F.col("salary_net_candidate").isNull()
                | (
                    F.col("salary_net_candidate").between(MIN_SALARY, MAX_SALARY)
                    & (
                        F.col("salary_from").isNull()
                        | F.col("salary_to").isNull()
                        | (F.col("salary_from") <= F.col("salary_to"))
                    )
                ),
                F.col("salary_net_candidate"),
            ),
        )
        .withColumn(
            "skills",
            F.expr(
                "array_sort(array_distinct(filter("
                "transform(coalesce(parsed_skills, array()), x -> lower(trim(x))), "
                "x -> x is not null and x <> '')))"
            ),
        )
        .withColumn("vacancy_id", F.col("vacancy_id").cast("string"))
        .withColumn("name", F.trim(F.col("name")))
        .withColumn("area_name", F.col("area_data.name"))
        .withColumn("description", F.coalesce(F.col("description"), F.lit("")))
        .withColumn("month", F.date_format("published_at", "yyyy-MM"))
        .withColumn(
            "skills_parse_failed",
            F.col("key_skills").isNotNull()
            & (F.trim("key_skills") != F.lit(""))
            & (F.trim("key_skills") != F.lit("[]"))
            & F.col("parsed_skills").isNull(),
        )
        .withColumn(
            "salary_currency_invalid",
            F.col("salary").isNotNull()
            & ~F.col("currency").isin("RUR", "RUB"),
        )
    )

    quality_checks = [
        # Обязательные поля нужны для идентификации вакансии и проверки ее сегмента
        (
            "required_id_and_title",
            parsed.filter(
                F.col("vacancy_id").isNull()
                | (F.trim("vacancy_id") == "")
                | F.col("name").isNull()
                | (F.col("name") == "")
            ).count(),
            "Проверяет, что у вакансии есть идентификатор и название, необходимые для отбора и дальнейшего анализа",
        ),
        # Некорректную или отсутствующую дату нельзя использовать для месячной партиции
        (
            "valid_publication_date",
            parsed.filter(F.col("published_at").isNull()).count(),
            "Выявляет пропущенные или некорректные даты публикации до распределения записей по месячным партициям",
        ),
        # Будущая дата обычно указывает на ошибку в исходной временной метке
        (
            "not_published_in_future",
            parsed.filter(F.col("published_at") > F.current_timestamp()).count(),
            "Выявляет даты из будущего, которые могут указывать на ошибку в исходных данных",
        ),
        # Крайние значения могут быть выбросами и искажать медианную зарплату
        (
            "salary_range_10000_to_2000000",
            parsed.filter(
                F.col("salary_net_candidate").isNotNull()
                & ~F.col("salary_net_candidate").between(MIN_SALARY, MAX_SALARY)
            ).count(),
            "Находит слишком низкие или высокие нормализованные зарплаты, которые могут исказить медиану",
        ),
        # Валюту без курса пересчета нельзя корректно сравнить с зарплатами в рублях
        (
            "supported_salary_currency",
            parsed.filter(F.col("salary_currency_invalid")).count(),
            "Находит зарплаты в валютах, для которых в проекте нет источника обменных курсов",
        ),
        # Без признака gross нельзя определить, нужно ли вычитать налог
        (
            "salary_gross_flag_present",
            parsed.filter(
                F.col("salary").isNotNull() & F.col("gross").isNull()
            ).count(),
            "Находит записи без признака gross, поэтому их зарплату после удержаний нельзя надежно рассчитать",
        ),
        # Проверяем разбор массива, чтобы не спутать ошибку формата с отсутствием навыков
        (
            "valid_skills_json",
            parsed.filter(F.col("skills_parse_failed")).count(),
            "Выявляет некорректный формат массива навыков, чтобы не принять ошибку разбора за пустой список",
        ),
        # Перепутанные границы дают некорректное среднее значение зарплаты
        (
            "ordered_salary_bounds",
            parsed.filter(
                F.col("salary_from").isNotNull()
                & F.col("salary_to").isNotNull()
                & (F.col("salary_from") > F.col("salary_to"))
            ).count(),
            "Выявляет перепутанные границы зарплаты, из-за которых неверно рассчитывается среднее значение",
        ),
        # Дубликаты вакансий завышают частоты навыков и стеков
        (
            "unique_vacancy_id",
            parsed.groupBy("vacancy_id").count().filter(F.col("count") > 1).count(),
            "Находит повторяющиеся идентификаторы, которые могли бы завысить число вакансий в стеках",
        ),
    ]

    valid = (
        parsed.filter(
            F.col("vacancy_id").isNotNull()
            & (F.trim("vacancy_id") != "")
            & F.col("name").isNotNull()
            & (F.col("name") != "")
            & F.col("published_at").isNotNull()
            & (F.col("published_at") <= F.current_timestamp())
            & (~F.col("skills_parse_failed"))
        )
        .dropDuplicates(["vacancy_id"])
        .filter(F.lower("name").contains(PYTHON_PATTERN))
    )

    silver = valid.select(
        "month",
        "vacancy_id",
        "name",
        "area_name",
        "published_at",
        "salary_from",
        "salary_to",
        "currency",
        "gross",
        "salary_net",
        "skills",
        "description",
    )
    return silver, quality_checks


def build_legacy_reference(bronze: DataFrame) -> tuple[DataFrame, float | None]:
    salary_schema = StructType(
        [
            StructField("from", StringType(), True),
            StructField("to", StringType(), True),
        ]
    )
    skills_schema = ArrayType(StringType(), True)
    legacy = (
        bronze.withColumn("salary_data", F.from_json("salary", salary_schema))
        .withColumn("parsed_skills", F.from_json("key_skills", skills_schema))
        .withColumn("salary_from", F.col("salary_data.from").cast("double"))
        .withColumn("salary_to", F.col("salary_data.to").cast("double"))
        .withColumn(
            "salary_legacy",
            F.when(
                F.col("salary_from").isNotNull() & F.col("salary_to").isNotNull(),
                (F.col("salary_from") + F.col("salary_to")) / F.lit(2.0),
            ).otherwise(F.coalesce("salary_from", "salary_to")),
        )
        .withColumn(
            "skills_legacy",
            F.expr(
                "array_sort(array_distinct(filter("
                "transform(coalesce(parsed_skills, array()), "
                "x -> lower(trim(translate(x, '[]{}''\"', '')))), "
                "x -> x is not null and x <> '' and length(x) < 25)))"
            ),
        )
        .filter(F.lower("name").contains(PYTHON_PATTERN))
        .filter(F.col("salary_legacy").between(20_000.0, 1_000_000.0))
        .select(
            F.col("vacancy_id").alias("vacancy_id"),
            F.col("salary_legacy").alias("salary_net"),
            F.col("skills_legacy").alias("skills"),
        )
    )
    median_row = legacy.agg(F.expr("percentile(salary_net, 0.5)").alias("median")).first()
    return legacy, median_row["median"]


def build_gold(source: DataFrame, threshold: int) -> DataFrame:
    combinations: list[DataFrame] = []
    base = source.select("vacancy_id", "salary_net", "skills")

    singles = base.select(
        "vacancy_id",
        "salary_net",
        F.posexplode("skills").alias("i", "skill"),
    ).select(
        "vacancy_id",
        "salary_net",
        F.lit(1).alias("stack_size"),
        F.col("skill").alias("stack"),
    )
    combinations.append(singles)

    exploded = base.select(
        "vacancy_id", "salary_net", F.posexplode("skills").alias("i", "skill")
    )
    left = exploded.alias("left")
    right = exploded.alias("right")
    pairs = (
        left.join(
            right,
            (F.col("left.vacancy_id") == F.col("right.vacancy_id"))
            & (F.col("left.i") < F.col("right.i")),
        )
        .select(
            F.col("left.vacancy_id").alias("vacancy_id"),
            F.col("left.salary_net").alias("salary_net"),
            F.lit(2).alias("stack_size"),
            F.concat_ws(
                " + ", F.array(F.col("left.skill"), F.col("right.skill"))
            ).alias("stack"),
        )
    )
    combinations.append(pairs)

    a = exploded.alias("a")
    b = exploded.alias("b")
    c = exploded.alias("c")
    triples = (
        a.join(
            b,
            (F.col("a.vacancy_id") == F.col("b.vacancy_id"))
            & (F.col("a.i") < F.col("b.i")),
        )
        .join(
            c,
            (F.col("a.vacancy_id") == F.col("c.vacancy_id"))
            & (F.col("b.i") < F.col("c.i")),
        )
        .select(
            F.col("a.vacancy_id").alias("vacancy_id"),
            F.col("a.salary_net").alias("salary_net"),
            F.lit(3).alias("stack_size"),
            F.concat_ws(
                " + ", F.array(F.col("a.skill"), F.col("b.skill"), F.col("c.skill"))
            ).alias("stack"),
        )
    )
    combinations.append(triples)

    all_stacks = combinations[0]
    for next_df in combinations[1:]:
        all_stacks = all_stacks.unionByName(next_df)

    aggregated = all_stacks.groupBy("stack_size", "stack").agg(
        F.countDistinct("vacancy_id").alias("vacancy_count"),
        F.count("salary_net").alias("salary_count"),
        F.expr("percentile(salary_net, 0.5)").alias("median_candidate"),
    )
    return aggregated.select(
        "stack_size",
        "stack",
        "vacancy_count",
        "salary_count",
        F.when(
            F.col("salary_count") >= F.lit(threshold),
            F.col("median_candidate"),
        )
        .otherwise(F.lit(None).cast("double"))
        .alias("median_salary_net"),
    )


def add_hw3_tag(table, snapshot_id: int) -> None:
    table.manage_snapshots().create_tag(snapshot_id, "hw3").commit()


def compare_gold_versions(
    hw3_version: pd.DataFrame, current_version: pd.DataFrame
) -> tuple[pd.DataFrame, int]:
    joined = hw3_version.merge(
        current_version,
        on=["stack_size", "stack"],
        how="outer",
        suffixes=("_hw3", "_current"),
        indicator=True,
    )
    same_median = (
        joined["median_salary_net_hw3"].eq(joined["median_salary_net_current"])
        | (
            joined["median_salary_net_hw3"].isna()
            & joined["median_salary_net_current"].isna()
        )
    )
    unchanged = (
        (joined["_merge"] == "both")
        & (joined["vacancy_count_hw3"] == joined["vacancy_count_current"])
        & (joined["salary_count_hw3"] == joined["salary_count_current"])
        & same_median
    )
    return joined, int((~unchanged).sum())


def run_ml_extension(bronze: DataFrame) -> dict[str, Any]:
    data = (
        bronze.select(
            F.to_timestamp(
                F.from_unixtime(F.col("published_at").cast("double") / 1000.0)
            ).alias("published_at"),
            F.lower("name").contains(PYTHON_PATTERN).cast("double").alias("label"),
            F.coalesce("description", F.lit("")).alias("description"),
        )
        .withColumn("month", F.date_format("published_at", "yyyy-MM"))
        .withColumn(
            "description",
            F.regexp_replace(
                F.regexp_replace("description", "<[^>]+>", " "),
                "&(?:[a-zA-Z]+|#[0-9]+);",
                " ",
            ),
        )
        .filter(F.col("published_at").isNotNull())
    )
    months = [row["month"] for row in data.select("month").distinct().orderBy("month").collect()]
    if len(months) < 3:
        raise ValueError("Spark ML needs at least three publication months for a train/test split.")
    test_months = months[-2:]
    train = data.filter(~F.col("month").isin(test_months))
    test = data.filter(F.col("month").isin(test_months))

    class_counts = {row["label"]: row["count"] for row in train.groupBy("label").count().collect()}
    if len(class_counts) != 2 or any(count == 0 for count in class_counts.values()):
        raise ValueError("Spark ML training split must contain both Python and non-Python vacancies.")
    total = sum(class_counts.values())
    weighted_train = train.withColumn(
        "class_weight",
        F.when(
            F.col("label") == 1.0,
            F.lit(total / (2.0 * class_counts[1.0])),
        ).otherwise(F.lit(total / (2.0 * class_counts[0.0]))),
    )

    tokenizer = RegexTokenizer(
        inputCol="description",
        outputCol="tokens",
        pattern=r"[^\p{L}\p{N}]+",
        minTokenLength=2,
        toLowercase=True,
    )
    hashing = HashingTF(inputCol="tokens", outputCol="features", numFeatures=1 << 16)
    classifier = LogisticRegression(
        labelCol="label",
        featuresCol="features",
        weightCol="class_weight",
        maxIter=40,
        regParam=0.1,
    )
    model = Pipeline(stages=[tokenizer, hashing, classifier]).fit(weighted_train)
    predictions = model.transform(test)
    auc = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC"
    ).evaluate(predictions)

    tp = predictions.filter((F.col("label") == 1.0) & (F.col("prediction") == 1.0)).count()
    fp = predictions.filter((F.col("label") == 0.0) & (F.col("prediction") == 1.0)).count()
    fn = predictions.filter((F.col("label") == 1.0) & (F.col("prediction") == 0.0)).count()
    tn = predictions.filter((F.col("label") == 0.0) & (F.col("prediction") == 0.0)).count()
    metrics = {
        "training_months": months[:-2],
        "test_months": test_months,
        "training_rows": train.count(),
        "test_rows": test.count(),
        "training_python_rows": int(class_counts[1.0]),
        "test_python_rows": test.filter(F.col("label") == 1.0).count(),
        "roc_auc": float(auc),
        "true_positive": tp,
        "false_positive": fp,
        "false_negative": fn,
        "true_negative": tn,
        "precision": tp / (tp + fp) if tp + fp else 0.0,
        "recall": tp / (tp + fn) if tp + fn else 0.0,
    }
    return metrics


def markdown_table(dataframe: pd.DataFrame) -> str:
    if dataframe.empty:
        return "_No rows._"
    headers = list(dataframe.columns)
    lines = ["| " + " | ".join(headers) + " |", "| " + " | ".join("---" for _ in headers) + " |"]
    for _, row in dataframe.iterrows():
        values = []
        for value in row.tolist():
            if pd.isna(value):
                values.append("—")
            elif isinstance(value, float):
                values.append(f"{value:,.2f}")
            else:
                values.append(str(value).replace("|", "\\|"))
        lines.append("| " + " | ".join(values) + " |")
    return "\n".join(lines)


def write_report(
    output_dir: Path,
    archive: Path,
    raw_count: int,
    python_count: int,
    silver_count: int,
    quality_checks: list[tuple[str, int, str]],
    prior_median: float | None,
    legacy_median: float | None,
    tops: dict[int, tuple[pd.DataFrame, pd.DataFrame]],
    snapshots: list[dict[str, Any]],
    comparison: dict[str, int],
    ml_metrics: dict[str, Any],
) -> Path:
    report_path = output_dir / "report.md"
    quality = pd.DataFrame(
        [
            {
                "Проверка": QUALITY_CHECK_LABELS.get(name, name),
                "Нарушений": count,
                "Что проверяет": explanation,
            }
            for name, count, explanation in quality_checks
        ]
    )
    sections = [
        "# Отчет по домашнему заданию № 8",
        "",
        "## Данные и вариант",
        f"Для работы использован архив `{archive.name}`, в котором обработано **{raw_count}** исходных записей. Вариант определялся так же, как в ДЗ № 3: в названии вакансии должно встречаться слово `python` без учета регистра. По этому правилу отобрано **{python_count}** вакансий, а после проверок Silver осталось **{silver_count}**. QA-вакансии с Python в названии сохранены, чтобы не менять исходный критерий отбора",
        "",
        "## Bronze / Silver / Gold",
        "На слое Bronze исходные данные сохранены в Iceberg без типизации: обычные поля записаны строками, а вложенные JSON-объекты и массивы оставлены JSON-строками",
        f"В Silver дата публикации преобразована из миллисекунд Unix-времени в timestamp, а навыки очищены и приведены к единому виду. Зарплата рассчитывается только для RUB/RUR и записей с известным признаком gross. Если валюта не поддерживается или данных о зарплате недостаточно, значение зарплаты остается пустым, но вакансия сохраняется. Для gross-зарплат использовано условное удержание {WITHHOLDING_RATE:.0%}; это упрощение для учебной работы, а не индивидуальный налоговый расчет. Таблица Silver разбита на партиции по месяцу публикации",
        "В Gold для каждого стека из одного, двух или трех навыков рассчитаны число вакансий и точная медиана зарплаты",
        "",
        "## Проверки качества данных",
        markdown_table(quality),
        "",
        "## Сверка с ДЗ № 3",
        f"В отчете ДЗ № 3 указана базовая медианная зарплата **{prior_median:,.0f} руб.**" if prior_median is not None else "В отчете ДЗ № 3 базовая медианная зарплата не указана",
        f"При повторном расчете исходной логикой на доступном архиве получена медиана **{legacy_median:,.0f} руб.**. В этом расчете использованы зарплаты от 20 тыс. до 1 млн рублей без пересчета gross в net" if legacy_median is not None else "Повторно рассчитать медиану по исходной логике не удалось",
        "Результаты новой витрины могут отличаться, поскольку в HW8 применены проверки качества, диапазон зарплат от 10 тыс. до 2 млн рублей и пересчет gross в net, тогда как в ДЗ № 3 использовался диапазон от 20 тыс. до 1 млн рублей и исходная зарплата",
        "В репозитории ДЗ № 3 есть скрипты и PDF-отчет, но нет полного набора сохраненных top-10 для прямой сверки. Поэтому таблицы Legacy ниже восстановлены повторным расчетом исходной формулой на доступном архиве и не являются копией результатов прежнего запуска",
        "",
    ]
    for size, (legacy_top, current_top) in tops.items():
        label = {1: "одиночные навыки", 2: "пары", 3: "тройки"}[size]
        sections.extend(
            [
                f"### Top-10: {label}",
                "В таблице Legacy показан повторный расчет по формуле ДЗ № 3, а в таблице Gold — результаты новой витрины с медианой net и порогом в 30 вакансий с указанной зарплатой",
                "",
                "**Legacy**",
                markdown_table(legacy_top),
                "",
                "**Gold**",
                markdown_table(current_top),
                "",
            ]
        )
    sections.extend(
        [
            "## Снапшоты Iceberg",
            markdown_table(pd.DataFrame(snapshots)),
            "",
            f"Первая версия Gold сохранена под тегом `hw3` и содержит **{comparison['hw3_rows']}** строк. В новой версии **{comparison['current_rows']}** строк, а в **{comparison['changed_rows']}** строках изменились медиана или факт ее наличия",
            "",
            "## Усложнение: Spark ML",
            "В качестве усложнения обучена логистическая регрессия Spark ML, которая по описанию вакансии предсказывает, содержит ли ее название слово `python`. Само название не используется как признак, чтобы модель не получала ответ напрямую. Для проверки качества оставлены два последних месяца публикаций",
            "",
            markdown_table(pd.DataFrame([{
                "train_months": ", ".join(ml_metrics["training_months"]),
                "test_months": ", ".join(ml_metrics["test_months"]),
                "train_rows": ml_metrics["training_rows"],
                "test_rows": ml_metrics["test_rows"],
                "ROC_AUC": ml_metrics["roc_auc"],
                "precision": ml_metrics["precision"],
                "recall": ml_metrics["recall"],
                "TP": ml_metrics["true_positive"],
                "FP": ml_metrics["false_positive"],
                "FN": ml_metrics["false_negative"],
                "TN": ml_metrics["true_negative"],
            }])),
            "",
            "Spark ML выбран потому, что его можно запустить локально без отдельного S3-хранилища или Kubernetes-кластера. В обучающей выборке Python-вакансий заметно меньше, чем остальных, поэтому применены веса классов; метрики следует оценивать с учетом этого дисбаланса",
            "",
            "## Артефакты",
            "В `catalog.db` хранится SQLite-каталог Iceberg, в `warehouse/` находятся таблицы и файлы данных с метаданными, а в `results/` собраны CSV с top-10, проверками качества, историей снапшотов и сравнением версий",
            "",
        ]
    )
    report_path.write_text("\n".join(sections), encoding="utf-8")
    return report_path


def create_tables_archive(output_dir: Path) -> Path:
    archive_path = output_dir.with_name(f"{output_dir.name}_tables.zip")
    if archive_path.exists():
        raise FileExistsError(
            f"Tables archive already exists: {archive_path}. Choose a new --output-dir."
        )
    with zipfile.ZipFile(archive_path, "w", compression=zipfile.ZIP_DEFLATED) as target:
        for relative_path in [Path("catalog.db"), Path("warehouse")]:
            source_path = output_dir / relative_path
            if source_path.is_file():
                target.write(source_path, relative_path.as_posix())
            elif source_path.is_dir():
                for file_path in source_path.rglob("*"):
                    if file_path.is_file():
                        target.write(
                            file_path,
                            file_path.relative_to(output_dir).as_posix(),
                        )
    return archive_path


def main() -> None:
    args = parse_args()
    archive = find_archive(args.archive)
    output_dir = args.output_dir.resolve()
    if output_dir.exists() and any(output_dir.iterdir()):
        raise FileExistsError(
            f"Output folder is not empty: {output_dir}. Choose a new --output-dir to preserve existing results."
        )
    output_dir.mkdir(parents=True, exist_ok=True)
    os.chdir(output_dir)
    results_dir = output_dir / "results"
    results_dir.mkdir()

    columns, rows = read_archive(archive)
    schema = StructType([StructField(column, StringType(), True) for column in columns])

    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    spark = (
        SparkSession.builder.appName("HW8-Iceberg-Lakehouse")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        bronze_df = spark.createDataFrame(rows, schema=schema)
        raw_count = bronze_df.count()
        python_count = bronze_df.filter(F.lower("name").contains(PYTHON_PATTERN)).count()
        catalog = create_catalog(output_dir)

        bronze_schema = pa.schema(
            [pa.field(column, pa.string()) for column in columns]
        )
        bronze_arrow = to_arrow(bronze_df, bronze_schema)
        write_iceberg_table(catalog, "bronze", bronze_arrow)

        silver_df, quality_checks = build_silver(bronze_df)
        silver_count = silver_df.count()
        silver_schema = pa.schema(
            [
                pa.field("month", pa.string()),
                pa.field("vacancy_id", pa.string()),
                pa.field("name", pa.string()),
                pa.field("area_name", pa.string()),
                pa.field("published_at", pa.timestamp("us")),
                pa.field("salary_from", pa.float64()),
                pa.field("salary_to", pa.float64()),
                pa.field("currency", pa.string()),
                pa.field("gross", pa.bool_()),
                pa.field("salary_net", pa.float64()),
                pa.field("skills", pa.list_(pa.string())),
                pa.field("description", pa.string()),
            ]
        )
        silver_arrow = to_arrow(silver_df, silver_schema)
        silver_partition = PartitionSpec(
            PartitionField(source_id=1, field_id=1000, transform="identity", name="month")
        )
        write_iceberg_table(
            catalog, "silver", silver_arrow, partition_spec=silver_partition
        )

        legacy_df, legacy_median = build_legacy_reference(bronze_df)
        legacy_gold = build_gold(legacy_df, threshold=3)
        gold_v1 = build_gold(silver_df.select("vacancy_id", "salary_net", "skills"), threshold=30)
        gold_v2 = build_gold(silver_df.select("vacancy_id", "salary_net", "skills"), threshold=10)

        tops: dict[int, tuple[pd.DataFrame, pd.DataFrame]] = {}
        for size in (1, 2, 3):
            legacy_top = (
                legacy_gold.filter(F.col("stack_size") == size)
                .orderBy(F.desc("vacancy_count"), F.asc("stack"))
                .limit(10)
                .toPandas()
            )
            current_top = (
                gold_v1.filter(F.col("stack_size") == size)
                .orderBy(F.desc("vacancy_count"), F.asc("stack"))
                .limit(10)
                .toPandas()
            )
            tops[size] = (legacy_top, current_top)
            legacy_top.to_csv(results_dir / f"legacy_top_{size}.csv", index=False)
            current_top.to_csv(results_dir / f"gold_top_{size}.csv", index=False)

        gold_schema = pa.schema(
            [
                pa.field("stack_size", pa.int32()),
                pa.field("stack", pa.string()),
                pa.field("vacancy_count", pa.int64()),
                pa.field("salary_count", pa.int64()),
                pa.field("median_salary_net", pa.float64()),
            ]
        )
        gold_arrow = to_arrow(gold_v1, gold_schema)
        gold_table = write_iceberg_table(catalog, "gold", gold_arrow)
        first_snapshot_id = gold_table.current_snapshot().snapshot_id
        add_hw3_tag(gold_table, first_snapshot_id)
        gold_table = write_iceberg_table(
            catalog, "gold", to_arrow(gold_v2, gold_schema), overwrite=True
        )
        current_snapshot_id = gold_table.current_snapshot().snapshot_id

        tag_snapshot = gold_table.snapshot_by_name("hw3")
        if tag_snapshot is None:
            raise RuntimeError("The hw3 snapshot tag was not found after the Gold update.")
        old_snapshot_data = gold_table.scan(snapshot_id=tag_snapshot.snapshot_id).to_arrow()
        current_snapshot_data = gold_table.scan(snapshot_id=current_snapshot_id).to_arrow()
        old_pd = old_snapshot_data.to_pandas()
        current_pd = current_snapshot_data.to_pandas()
        joined, changed_rows = compare_gold_versions(old_pd, current_pd)
        comparison = {
            "hw3_rows": len(old_pd),
            "current_rows": len(current_pd),
            "changed_rows": changed_rows,
        }

        snapshot_records = [
            {
                "snapshot_id": snapshot.snapshot_id,
                "committed_at": datetime.fromtimestamp(
                    snapshot.timestamp_ms / 1000, timezone.utc
                ).isoformat(),
                "operation": snapshot.summary.get("operation", "unknown"),
                "tag_hw3": snapshot.snapshot_id == tag_snapshot.snapshot_id,
            }
            for snapshot in gold_table.snapshots()
        ]
        pd.DataFrame(snapshot_records).to_csv(
            results_dir / "gold_snapshots.csv", index=False
        )
        pd.DataFrame(
            [
                {
                    "Проверка": QUALITY_CHECK_LABELS.get(name, name),
                    "Нарушений": count,
                    "Что проверяет": explanation,
                }
                for name, count, explanation in quality_checks
            ]
        ).to_csv(results_dir / "quality_checks.csv", index=False, encoding="utf-8-sig")
        joined["difference"] = (
            joined["median_salary_net_current"] - joined["median_salary_net_hw3"]
        )
        joined.loc[
            joined["median_salary_net_current"].isna()
            | joined["median_salary_net_hw3"].isna(),
            "difference",
        ] = None
        joined[
            [
                "stack_size",
                "stack",
                "vacancy_count_hw3",
                "vacancy_count_current",
                "salary_count_hw3",
                "salary_count_current",
                "median_salary_net_hw3",
                "median_salary_net_current",
                "difference",
            ]
        ].to_csv(results_dir / "gold_version_comparison.csv", index=False)

        ml_metrics = run_ml_extension(bronze_df)
        (results_dir / "spark_ml_metrics.json").write_text(
            json.dumps(ml_metrics, ensure_ascii=False, indent=2), encoding="utf-8"
        )

        prior_median = 184_000.0
        report_path = write_report(
            output_dir,
            archive,
            raw_count,
            python_count,
            silver_count,
            quality_checks,
            prior_median,
            legacy_median,
            tops,
            snapshot_records,
            comparison,
            ml_metrics,
        )
        tables_archive = create_tables_archive(output_dir)

        print(f"Input records: {raw_count}")
        print(f"Python-title vacancies: {python_count}")
        print(f"Silver rows: {silver_count}")
        print(f"Gold snapshots: {len(snapshot_records)}")
        print(f"Report: {report_path}")
        print(f"Iceberg archive: {tables_archive}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
