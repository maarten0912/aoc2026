"""Small worked examples of the Puzzle shapes, on made-up inputs.

Not Advent of Code puzzles: each one is a tiny invented problem that shows when
a shape is the natural fit. Run them all with:

    uv run python -m examples.techniques
"""

from pyspark.sql import Window
from pyspark.sql import functions as F

from aoclib import Puzzle
from aoclib.spark import get_spark


# --- p.lines: one record per line ---------------------------------------------
# Most inputs are "one thing per line". Parse each line into columns with
# built-in functions, then aggregate. No Python loop, no UDF.

def biggest_per_line_summed(p: Puzzle):
    numbers = p.lines.select(
        F.transform(F.split("line", r"\s+"), lambda x: x.cast("long")).alias("ns")
    )
    return numbers.agg(F.sum(F.array_max("ns")))


# --- p.lines + i: when order matters ------------------------------------------
# Spark does not keep rows in order. `i` is the line number, so a window ordered
# by it can look at the previous line. Without `i` there would be no "previous".

def count_increases(p: Puzzle):
    n = p.lines.select("i", F.col("line").cast("long").alias("n"))
    # A window cannot sit inside an aggregate: compute it as a column first.
    n = n.withColumn("previous", F.lag("n").over(Window.orderBy("i")))
    return n.agg(F.count_if(F.col("n") > F.col("previous")))


# --- p.blocks: sections separated by blank lines --------------------------------
# `block` tells you which section a line belongs to, so groupBy("block") works
# on whole sections at once.

def largest_block_total(p: Puzzle):
    totals = p.blocks.groupBy("block").agg(F.sum(F.col("line").cast("long")).alias("total"))
    return totals.agg(F.max("total"))


# --- p.grid: one record per cell ----------------------------------------------
# A grid as (r, c, ch) turns "look at the neighbours" into a join on shifted
# coordinates. Here: how many '#' cells touch another '#' (up, down, left, right).

def touching_walls(p: Puzzle):
    walls = p.grid.where("ch = '#'").select("r", "c")
    steps = p.spark.createDataFrame([(0, 1), (1, 0), (0, -1), (-1, 0)], "dr int, dc int")
    neighbours = walls.crossJoin(steps).select(
        (F.col("r") + F.col("dr")).alias("r"), (F.col("c") + F.col("dc")).alias("c")
    )
    return neighbours.join(walls, ["r", "c"], "left_semi").select("r", "c").distinct().count()


# --- p.grid + a loop: breadth-first search --------------------------------------
# Some problems are iterative. Each round is a join; localCheckpoint() cuts the
# plan so it does not grow with every round. Shortest path from S to E, '#' blocked.

def shortest_path(p: Puzzle):
    open_cells = p.grid.where("ch != '#'").cache()
    steps = p.spark.createDataFrame([(0, 1), (1, 0), (0, -1), (-1, 0)], "dr int, dc int")
    frontier = open_cells.where("ch = 'S'").select("r", "c")
    seen = frontier
    for distance in range(1, 10_000):
        frontier = (
            frontier.crossJoin(steps)
            .select((F.col("r") + F.col("dr")).alias("r"), (F.col("c") + F.col("dc")).alias("c"))
            .join(open_cells, ["r", "c"])
            .join(seen, ["r", "c"], "left_anti")
            .select("r", "c", "ch")
            .distinct()
            .localCheckpoint()
        )
        if frontier.where("ch = 'E'").count():
            return distance
        if frontier.isEmpty():
            return None
        seen = seen.union(frontier.select("r", "c")).localCheckpoint()


# --- p.rows / p.text: plain Python for the odd bits ------------------------------
# Inputs often start with a header in another format. Parse that in Python from
# p.rows, then hand the rest to Spark.
#
# p.spark is for making DataFrames that are not in the input: createDataFrame
# from parsed values, range() to generate a search space, or sql().

def multiples_below_limit(p: Puzzle):
    limit = int(p.rows[0].removeprefix("limit: "))          # header, plain Python
    factors = p.lines.where("i > 0").select(F.col("line").cast("long").alias("f"))
    candidates = p.spark.range(1, limit).withColumnRenamed("id", "n")  # 1 .. limit-1
    hits = candidates.join(factors, F.col("n") % F.col("f") == 0, "left_semi")
    return hits.agg(F.sum("n"))


# --- p.spark.sql: the same thing in SQL -----------------------------------------
# Puzzle DataFrames can be passed straight into a query as named arguments.

def count_increases_sql(p: Puzzle):
    return p.spark.sql(
        """
        select count_if(n > previous)
        from (
            select cast(line as long) as n,
                   lag(cast(line as long)) over (order by i) as previous
            from {lines}
        )
        """,
        lines=p.lines,
    )


# --- p.is_example: when the example uses other constants ------------------------

def cells_within_reach(p: Puzzle):
    reach = 2 if p.is_example else 50
    return p.grid.where(F.col("r") + F.col("c") <= reach).count()


EXAMPLES = [
    (biggest_per_line_summed, "3 9 4\n10 2\n7", 26),
    (count_increases, "5\n7\n6\n8\n9", 3),
    (count_increases_sql, "5\n7\n6\n8\n9", 3),
    (largest_block_total, "1\n2\n\n10\n\n4\n4", 10),
    (touching_walls, "#..\n##.\n..#", 3),
    (shortest_path, "S.#\n#..\n#.E", 4),
    (multiples_below_limit, "limit: 10\n3\n5", 23),
    (cells_within_reach, "...\n...\n...", 6),
]


if __name__ == "__main__":
    spark = get_spark()
    for function, text, expected in EXAMPLES:
        got = function(Puzzle(spark, text, is_example=True))
        if hasattr(got, "first"):
            got = got.first()[0]
        print(f"{'ok ' if got == expected else 'BAD'} {function.__name__}: {got}")
