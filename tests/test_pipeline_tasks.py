import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd

# Airflow configures logging during import. Keep all test runtime state isolated
# from the developer's real Airflow home and from read-only system directories.
_PREVIOUS_AIRFLOW_HOME = os.environ.get("AIRFLOW_HOME")
_PREVIOUS_LOAD_EXAMPLES = os.environ.get("AIRFLOW__CORE__LOAD_EXAMPLES")
_TEST_AIRFLOW_HOME = tempfile.TemporaryDirectory()
os.environ["AIRFLOW_HOME"] = _TEST_AIRFLOW_HOME.name
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"


def tearDownModule() -> None:
    _TEST_AIRFLOW_HOME.cleanup()

    if _PREVIOUS_AIRFLOW_HOME is None:
        os.environ.pop("AIRFLOW_HOME", None)
    else:
        os.environ["AIRFLOW_HOME"] = _PREVIOUS_AIRFLOW_HOME

    if _PREVIOUS_LOAD_EXAMPLES is None:
        os.environ.pop("AIRFLOW__CORE__LOAD_EXAMPLES", None)
    else:
        os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = _PREVIOUS_LOAD_EXAMPLES


def sales_frame(rows: list[dict]) -> pd.DataFrame:
    """Build a transaction frame with the pipeline's expected columns."""
    return pd.DataFrame(rows)


class PipelineTaskTests(unittest.TestCase):
    def test_validation_removes_each_supported_invalid_row_type(self) -> None:
        from shoptrack.tasks.validate import validate_and_clean_file

        with tempfile.TemporaryDirectory() as temp_directory:
            workspace = Path(temp_directory)
            source_file = workspace / "sales_north.csv"
            validated_directory = workspace / "validated"
            sales_frame(
                [
                    {
                        "transaction_id": "N-100001",
                        "product_name": "Router",
                        "quantity": 2,
                        "unit_price": 100.0,
                        "sale_date": "2026-07-30",
                        "status": "completed",
                    },
                    {
                        "transaction_id": "N-100002",
                        "product_name": "Cable",
                        "quantity": None,
                        "unit_price": 20.0,
                        "sale_date": "2026-07-30",
                        "status": "completed",
                    },
                    {
                        "transaction_id": "N-100003",
                        "product_name": "Adapter",
                        "quantity": 1,
                        "unit_price": -5.0,
                        "sale_date": "2026-07-30",
                        "status": "returned",
                    },
                    {
                        "transaction_id": "N-100001",
                        "product_name": "Router",
                        "quantity": 1,
                        "unit_price": 100.0,
                        "sale_date": "2026-07-30",
                        "status": "completed",
                    },
                ]
            ).to_csv(source_file, index=False)

            with patch(
                "shoptrack.tasks.validate.VALIDATED_DIR",
                validated_directory,
            ):
                result = validate_and_clean_file(str(source_file))

            cleaned = pd.read_csv(result["cleaned_file"])
            self.assertEqual(result["original_rows"], 4)
            self.assertEqual(result["removed_rows"], 3)
            self.assertEqual(result["null_quantity_rows"], 1)
            self.assertEqual(result["negative_price_rows"], 1)
            self.assertEqual(result["duplicate_transaction_rows"], 1)
            self.assertEqual(cleaned["transaction_id"].tolist(), ["N-100001"])

    def test_transform_combines_branches_and_calculates_revenue(self) -> None:
        from shoptrack.tasks.transform import (
            check_output_quality,
            combine_cleaned_files,
        )

        with tempfile.TemporaryDirectory() as temp_directory:
            workspace = Path(temp_directory)
            cleaned_files = []

            for branch, prefix in (
                ("north", "N"),
                ("south", "S"),
                ("west", "W"),
            ):
                file_path = workspace / f"sales_{branch}.csv"
                sales_frame(
                    [
                        {
                            "transaction_id": f"{prefix}-100001",
                            "product_name": "Demo Product",
                            "quantity": 2,
                            "unit_price": 25.0,
                            "sale_date": "2026-07-30",
                            "status": "completed",
                        }
                    ]
                ).to_csv(file_path, index=False)
                cleaned_files.append(str(file_path))

            with patch(
                "shoptrack.tasks.transform.PROCESSED_DIR",
                workspace / "processed",
            ):
                result = combine_cleaned_files(
                    cleaned_files,
                    run_date="2026-07-30",
                )
                quality = check_output_quality(result["combined_file"])

            combined = pd.read_csv(result["combined_file"])
            self.assertEqual(result["combined_rows"], 3)
            self.assertEqual(result["source_file_count"], 3)
            self.assertEqual(quality["distinct_branches"], ["North", "South", "West"])
            self.assertEqual(combined["revenue"].tolist(), [50.0, 50.0, 50.0])

    def test_load_uses_runtime_configuration_and_upsert_sql(self) -> None:
        from shoptrack.tasks.load import load_daily_sales_summary

        with tempfile.TemporaryDirectory() as temp_directory:
            combined_file = Path(temp_directory) / "combined.csv"
            pd.DataFrame(
                [
                    {
                        "transaction_id": "N-100001",
                        "branch": "North",
                        "revenue": 50.0,
                    },
                    {
                        "transaction_id": "S-100001",
                        "branch": "South",
                        "revenue": 75.0,
                    },
                ]
            ).to_csv(combined_file, index=False)

            connection = MagicMock()
            cursor = connection.cursor.return_value.__enter__.return_value
            cursor.fetchall.return_value = [
                ("2026-07-30", "North", 50.0, 1),
                ("2026-07-30", "South", 75.0, 1),
            ]
            environment = {
                "SHOPTRACK_DB_HOST": "db.internal",
                "SHOPTRACK_DB_PORT": "5433",
                "SHOPTRACK_DB_NAME": "shoptrack_test",
                "SHOPTRACK_DB_USER": "pipeline_test",
                "SHOPTRACK_DB_PASSWORD": "runtime-only-password",
            }

            with patch.dict(os.environ, environment, clear=True):
                with patch(
                    "shoptrack.tasks.load.psycopg2.connect",
                    return_value=connection,
                ) as connect:
                    result = load_daily_sales_summary(
                        str(combined_file),
                        run_date="2026-07-30",
                    )

            connect.assert_called_once_with(
                host="db.internal",
                port=5433,
                dbname="shoptrack_test",
                user="pipeline_test",
                password="runtime-only-password",
            )
            executed_sql = [
                call.args[0]
                for call in cursor.execute.call_args_list
                if call.args
            ]
            self.assertTrue(
                any("ON CONFLICT (summary_date, branch)" in sql for sql in executed_sql)
            )
            self.assertEqual(result["inserted_row_count"], 2)
            connection.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
