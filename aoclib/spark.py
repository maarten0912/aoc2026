"""A local SparkSession tuned for tiny inputs and quick feedback."""

import logging
import os
import signal
import sys
import threading
from functools import cache

from pyspark.logger import PySparkLogger
from pyspark.sql import SparkSession

from .config import ROOT, setting


@cache
def get_spark() -> SparkSession:
    # Python workers must use the venv interpreter and be able to import aoclib.
    os.environ["PYSPARK_PYTHON"] = os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    os.environ["PYTHONPATH"] = os.pathsep.join(
        filter(None, [str(ROOT), os.environ.get("PYTHONPATH")])
    )
    log_config = (ROOT / "aoclib" / "log4j2.properties").as_uri()
    config = {
        "spark.driver.memory": "6g",
        "spark.driver.host": "127.0.0.1",
        "spark.driver.bindAddress": "127.0.0.1",
        "spark.driver.extraJavaOptions": f"-Dlog4j2.configurationFile={log_config}",
        # Inputs are a few KB: Spark's default of 200 shuffle partitions is pure overhead.
        "spark.sql.shuffle.partitions": "4",
        "spark.default.parallelism": "4",
        # Files (large custom inputs) are still split across every core.
        "spark.sql.leafNodeDefaultParallelism": str(os.cpu_count() or 4),
        "spark.sql.execution.arrow.pyspark.enabled": "true",
        # Recursive CTEs stop at depth 100 by default; grid puzzles go far deeper.
        "spark.sql.cteRecursionLevelLimit": "100000",
        "spark.ui.enabled": "true" if setting("AOC_SPARK_UI") else "false",
        "spark.ui.showConsoleProgress": "false",
    }
    # PySpark also logs every bad query as JSON; the raised exception already says it.
    for name in ("DataFrameQueryContextLogger", "SQLQueryContextLogger"):
        PySparkLogger.getLogger(name).disabled = True
    builder = SparkSession.builder.master("local[*]").appName("aoc")
    for key, value in config.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    _cancel_on_ctrl_c(spark)
    return spark


def _cancel_on_ctrl_c(spark: SparkSession) -> None:
    """Replace PySpark's Ctrl+C handler, which prints tracebacks when a job is running.

    It cancels jobs on the interrupted thread, in the middle of a py4j call. Doing
    that on a second thread keeps the connection and the output clean.
    """

    def handler(signum, frame):
        cancel = threading.Thread(target=spark.sparkContext.cancelAllJobs, daemon=True)
        cancel.start()
        cancel.join(timeout=5)
        raise KeyboardInterrupt

    signal.signal(signal.SIGINT, handler)
    logging.getLogger().addFilter(
        lambda record: "while sending command" not in record.getMessage()
    )
