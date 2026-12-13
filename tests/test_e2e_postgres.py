"""Actual end-to-end ingest -> validate -> transform -> PostgreSQL upsert smoke test.

Run with SHOPTRACK_RUN_INTEGRATION=1 and an isolated PostgreSQL database.
This test creates output under ignored data/ folders and does not use production records.
"""
import os
import unittest
from datetime import date

import psycopg2

from shoptrack.config import load_target_database_config


@unittest.skipUnless(
    os.environ.get("SHOPTRACK_RUN_INTEGRATION") == "1",
    "Requires a disposable PostgreSQL database and SHOPTRACK_RUN_INTEGRATION=1",
)
class PipelinePostgresIntegrationTests(unittest.TestCase):
    def test_pipeline_runs_twice_without_duplicate_summary_rows(self):
        from scripts.generate_data import main as generate_data
        from shoptrack.tasks.ingest import collect_input_file_paths
        from shoptrack.tasks.validate import validate_and_clean_file
        from shoptrack.tasks.transform import combine_cleaned_files, check_output_quality
        from shoptrack.tasks.load import load_daily_sales_summary

        config = load_target_database_config()

        # The CI service database is disposable. Never run against a real warehouse.
        self.assertEqual(config.name, "shoptrack_test")

        with psycopg2.connect(
            host=config.host,
            port=config.port,
            dbname=config.name,
            user=config.user,
            password=config.password,
        ) as conn:
            with conn.cursor() as cursor:
                cursor.execute("DROP TABLE IF EXISTS daily_sales_summary")

        generate_data()
        raw_files = collect_input_file_paths()
        self.assertEqual(len(raw_files), 3)

        validated = [validate_and_clean_file(path) for path in raw_files]
        self.assertEqual(len(validated), 3)
        self.assertTrue(all(item["cleaned_rows"] > 0 for item in validated))
        cleaned_paths = [item["cleaned_file"] for item in validated]

        run_date = date.today().isoformat()
        combined = combine_cleaned_files(cleaned_paths, run_date)
        quality = check_output_quality(combined["combined_file"])
        self.assertEqual(quality["distinct_branches"], ["North", "South", "West"])
        self.assertEqual(quality["row_count"], sum(x["cleaned_rows"] for x in validated))

        first = load_daily_sales_summary(combined["combined_file"], run_date)
        second = load_daily_sales_summary(combined["combined_file"], run_date)
        self.assertEqual(first["inserted_row_count"], 3)
        self.assertEqual(second["inserted_row_count"], 3)

        with psycopg2.connect(
            host=config.host,
            port=config.port,
            dbname=config.name,
            user=config.user,
            password=config.password,
        ) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    "SELECT COUNT(*), SUM(transaction_count), SUM(total_revenue) "
                    "FROM daily_sales_summary WHERE summary_date = %s",
                    (run_date,),
                )
                count, transactions, revenue = cursor.fetchone()

        self.assertEqual(count, 3, "Upsert must not duplicate daily summaries")
        self.assertEqual(transactions, quality["row_count"])
        self.assertGreater(revenue, 0)


if __name__ == "__main__":
    unittest.main()
