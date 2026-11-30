"""Day __DAY__: https://adventofcode.com/__YEAR__/day/__DAY__"""

from pyspark.sql import Window
from pyspark.sql import functions as F

from aoclib import Puzzle


def part1(p: Puzzle):
    p.lines  # (i, line). Also: p.grid, p.blocks, p.rows, p.text, p.spark
    return None  # a value, or a DataFrame holding exactly one value


def part2(p: Puzzle):
    return None
