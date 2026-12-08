"""Run the migrated lab against a staged accounts.csv and transactions.csv.

Set TASTY_BYTES_INPUT_STAGE and TASTY_BYTES_OUTPUT_SCHEMA before running.
Use a dedicated output schema: the jobs overwrite their result tables.
"""

import sys
from pathlib import Path

# The migrated scripts use sibling imports; preserve them without editing the jobs.
sys.path.insert(0, str(Path(__file__).resolve().parent / "jobs"))

import analyze
import ingest
import transform
from scos_runtime import input_path, output_table, start_spark


def main():
    input_path("accounts.csv")
    input_path("transactions.csv")
    output_table("clean_accounts")

    spark = start_spark()
    try:
        for job in (ingest, transform, analyze):
            print(f"Running {job.__name__}", flush=True)
            job.run(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
