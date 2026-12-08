"""SCOS Migration Output: shared Snowpark Connect session and lab I/O settings."""

import os
import re

from snowflake import snowpark_connect


def output_table(name):
    """Require an explicit destination to avoid writing to an ambient schema."""
    namespace = os.environ.get("TASTY_BYTES_OUTPUT_SCHEMA", "")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*", namespace):
        raise ValueError("Set TASTY_BYTES_OUTPUT_SCHEMA to an unquoted DATABASE.SCHEMA dedicated to this lab.")
    return f"{namespace.upper()}.TASTY_BYTES_{name.upper()}"


def input_path(filename):
    stage = os.environ.get("TASTY_BYTES_INPUT_STAGE", "").rstrip("/")
    if not re.fullmatch(r"@[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*(?:/[A-Za-z0-9_.-]+)*", stage):
        raise ValueError("Set TASTY_BYTES_INPUT_STAGE to @DATABASE.SCHEMA.STAGE[/path].")
    return f"{stage}/{filename}"


def read_output(spark, name):
    frame = spark.table(output_table(name))
    # Snowflake stores unquoted names in uppercase; the lab checks lowercase names.
    return frame.toDF(*(column.lower() for column in frame.columns))


def start_spark():
    output_table("pipeline_runs")
    connection = os.environ.get("TASTY_BYTES_CONNECTION")
    parameters = {"connection_name": connection} if connection else None
    return snowpark_connect.init_spark_session(connection_parameters=parameters)
