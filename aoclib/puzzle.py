from functools import cached_property

import pyarrow as pa
from pyspark.sql import DataFrame, SparkSession


class Puzzle:
    """One puzzle input, in the shapes you usually want it.

    Spark does not keep rows in order, so every DataFrame carries its position.
    All positions are 0-based.
    """

    def __init__(self, spark: SparkSession, text: str, is_example: bool = False):
        self.spark = spark
        self.text = text.replace("\r\n", "\n").rstrip("\n")
        self.is_example = is_example  # for puzzles whose example uses other constants

    @cached_property
    def rows(self) -> list[str]:
        """Plain Python list of lines."""
        return self.text.split("\n")

    @cached_property
    def lines(self) -> DataFrame:
        """(i, line)"""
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
        records = [(r, c, ch) for r, row in enumerate(self.rows) for c, ch in enumerate(row)]
        return self._frame(records, r=pa.int64(), c=pa.int64(), ch=pa.string())

    def _frame(self, records: list[tuple], **columns: pa.DataType) -> DataFrame:
        values = list(zip(*records)) if records else [[] for _ in columns]
        table = pa.table(
            {name: pa.array(v, type=t) for (name, t), v in zip(columns.items(), values)}
        )
        return self.spark.createDataFrame(table)
