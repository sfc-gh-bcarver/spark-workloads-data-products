"""Lab launcher for the FINANCE_PIPELINE Code Bundle.

Added by the quickstart; it is not part of the migration output. The migrated jobs read
their input stage and output schema from environment variables (see jobs/scos_runtime.py)
and refuse to run without them. This launcher supplies the lab's objects as defaults, then
runs the stage named in its first argument with the skill's own session and job code:

    EXECUTE CODE BUNDLE DEMO_DB.FINANCE.FINANCE_PIPELINE
        ENTRYPOINT = 'lab_entrypoint.py'
        ARGUMENTS = ('ingest');

Stages: ingest, transform, analyze, or all (the default). Set TASTY_BYTES_INPUT_STAGE or
TASTY_BYTES_OUTPUT_SCHEMA to run against other objects.
"""

import os
import sys
from pathlib import Path

os.environ.setdefault("TASTY_BYTES_INPUT_STAGE", "@DEMO_DB.FINANCE.LAB_STAGE")
os.environ.setdefault("TASTY_BYTES_OUTPUT_SCHEMA", "DEMO_DB.FINANCE")

# The migrated scripts use sibling imports, as in the skill's run_bundle.py.
sys.path.insert(0, str(Path(__file__).resolve().parent / "jobs"))

import analyze
import ingest
import transform
from scos_runtime import start_spark

STAGES = {
    "ingest": (ingest,),
    "transform": (transform,),
    "analyze": (analyze,),
    "all": (ingest, transform, analyze),
}


def main(argv):
    stage = argv[0] if argv else "all"
    if stage not in STAGES:
        raise SystemExit(f"Unknown stage {stage!r}. Use one of: {', '.join(STAGES)}")

    spark = start_spark()
    try:
        for job in STAGES[stage]:
            print(f"Running {job.__name__}", flush=True)
            job.run(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main(sys.argv[1:])
