import os
import sys
import unittest

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.types import ArrayType, DoubleType, StringType, StructField, StructType

from hw8_pipeline import build_gold, compare_gold_versions


class GoldVersionComparisonTests(unittest.TestCase):
    def test_null_medians_are_equal_when_comparing_snapshots(self):
        hw3 = pd.DataFrame(
            [
                (1, "same null", 2, 0, None),
                (1, "same median", 3, 3, 100.0),
                (2, "new median", 4, 2, None),
                (3, "changed count", 5, 5, 200.0),
            ],
            columns=[
                "stack_size",
                "stack",
                "vacancy_count",
                "salary_count",
                "median_salary_net",
            ],
        )
        current = pd.DataFrame(
            [
                (1, "same null", 2, 0, None),
                (1, "same median", 3, 3, 100.0),
                (2, "new median", 4, 2, 150.0),
                (3, "changed count", 6, 5, 200.0),
            ],
            columns=hw3.columns,
        )

        _, changed_count = compare_gold_versions(hw3, current)

        self.assertEqual(changed_count, 2)


class GoldAggregationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("HW8-Gold-Tests")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_stack_counts_exact_medians_and_salary_threshold(self):
        schema = StructType(
            [
                StructField("vacancy_id", StringType(), False),
                StructField("salary_net", DoubleType(), True),
                StructField("skills", ArrayType(StringType()), False),
            ]
        )
        source = self.spark.createDataFrame(
            [
                ("v1", 100.0, ["a", "b", "c"]),
                ("v2", 200.0, ["a", "b"]),
                ("v3", None, ["a", "d"]),
            ],
            schema,
        )

        rows = {
            (row["stack_size"], row["stack"]): row.asDict()
            for row in build_gold(source, threshold=2).collect()
        }

        self.assertEqual(rows[(1, "a")]["vacancy_count"], 3)
        self.assertEqual(rows[(1, "a")]["salary_count"], 2)
        self.assertEqual(rows[(1, "a")]["median_salary_net"], 150.0)
        self.assertEqual(rows[(2, "a + b")]["vacancy_count"], 2)
        self.assertEqual(rows[(2, "a + b")]["median_salary_net"], 150.0)
        self.assertEqual(rows[(3, "a + b + c")]["salary_count"], 1)
        self.assertIsNone(rows[(3, "a + b + c")]["median_salary_net"])


if __name__ == "__main__":
    unittest.main()
