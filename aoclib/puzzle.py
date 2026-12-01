import gzip
from functools import cached_property
from pathlib import Path

import pyarrow as pa
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


def _clean(text: str) -> str:
    return text.replace("\r\n", "\n").rstrip("\n")


class Puzzle:
    """One puzzle input, in the shapes you usually want it.

    Spark does not keep rows in order, so every DataFrame carries its position.
    All positions are 0-based.

    Given a `path` instead of `text`, `lines` and `grid` are read by Spark itself
    (`.gz` works), so inputs larger than driver memory are fine. `text`, `rows`
    and `blocks` still load the whole file into Python.
    """

    def __init__(
        self,
        spark: SparkSession,
        text: str | None = None,
        is_example: bool = False,
        path: Path | None = None,
    ):
        if (text is None) == (path is None):
            raise ValueError("Puzzle needs either text or path")
        self.spark = spark
        self.path = path
        self.is_example = is_example  # for puzzles whose example uses other constants
        if text is not None:
            self.text = _clean(text)

    @cached_property
    def text(self) -> str:
        """The whole input as one string."""
        assert self.path is not None
        with (gzip.open if self.path.suffix == ".gz" else open)(self.path, "rt") as file:
            return _clean(file.read())

    @cached_property
    def rows(self) -> list[str]:
        """Plain Python list of lines."""
        return self.text.split("\n")

    @cached_property
    def lines(self) -> DataFrame:
        """(i, line)"""
        if self.path is not None:
            return self._read_lines()
        return self._frame(
            [(i, line) for i, line in enumerate(self.rows)],
            i=pa.int64(),
            line=pa.string(),
        )

    @cached_property
    def blocks(self) -> DataFrame:
        """(block, i, line) for inputs with blank-line separated sections.

        `i` restarts at 0 in every block.
        """
        records = [
            (block, i, line)
            for block, chunk in enumerate(self.text.split("\n\n"))
            for i, line in enumerate(chunk.strip("\n").split("\n"))
        ]
        return self._frame(records, block=pa.int64(), i=pa.int64(), line=pa.string())

    @cached_property
    def grid(self) -> DataFrame:
        """(r, c, ch), one row per character."""
        if self.path is not None:
            return (
                self.lines.select(F.col("i").alias("r"), F.posexplode(F.split("line", "")))
                .where(F.col("col") != "")  # split gives [""] for an empty line
                .select("r", F.col("pos").cast("bigint").alias("c"), F.col("col").alias("ch"))
            )
        records = [(r, c, ch) for r, row in enumerate(self.rows) for c, ch in enumerate(row)]
        return self._frame(records, r=pa.int64(), c=pa.int64(), ch=pa.string())

    def _read_lines(self) -> DataFrame:
        raw = self.spark.read.text(str(self.path))
        if raw.rdd.getNumPartitions() == 1:  # always the case for .gz, which cannot be split
            return raw.select(F.monotonically_increasing_id().alias("i"), raw.value.alias("line"))
        # The id is (partition << 33) + row within the partition: add up earlier partitions.
        part = F.spark_partition_id()
        raw = raw.select(
            part.alias("part"),
            (F.monotonically_increasing_id() - F.shiftleft(part.cast("bigint"), 33)).alias("pos"),
            raw.value.alias("line"),
        )
        before = Window.orderBy("part").rowsBetween(Window.unboundedPreceding, -1)
        offsets = raw.groupBy("part").count().select(
            "part", F.coalesce(F.sum("count").over(before), F.lit(0)).alias("offset")
        )
        return raw.join(F.broadcast(offsets), "part").select(
            (F.col("offset") + F.col("pos")).alias("i"), "line"
        )

    def _frame(self, records: list[tuple], **columns: pa.DataType) -> DataFrame:
        values = list(zip(*records)) if records else [[] for _ in columns]
        table = pa.table(
            {name: pa.array(v, type=t) for (name, t), v in zip(columns.items(), values)}
        )
        return self.spark.createDataFrame(table)
