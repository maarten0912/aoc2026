# aoc2026

[Advent of Code 2026](https://adventofcode.com/2026) in PySpark. Twelve days, from 1 December.

## Setup (once)

Needs [uv](https://docs.astral.sh/uv/) and Java 17 or newer. Everything Python,
including Spark, is installed into `.venv/` inside this repo.

```bash
cp .env.example .env
```

Paste your `session` cookie into `.env` (see the comment there), then:

```bash
./aoc new 1
```

## Each puzzle

Puzzles unlock at 00:00 EST (06:00 CET).

```bash
./aoc start
```

This creates the day folder, waits for the unlock if needed, downloads the input
and example, opens the puzzle and re-runs your solution on every save. Edit
`days/dayNN/solution.py`, and when the answer looks right, in a second terminal:

```bash
./aoc submit
```

After a correct part 1 the example answer for part 2 is fetched and the watcher
carries on with part 2.

## Commands

The day is optional. `start` and `new` default to today's puzzle, the rest to the
solution you edited last. `-p 1` or `-p 2` selects a part.

| command              | does                                                     |
| -------------------- | -------------------------------------------------------- |
| `./aoc start [day]`  | set up, open and watch (`--no-open` skips the browser)   |
| `./aoc new [day]`    | create the folder and download what is missing           |
| `./aoc watch [day]`  | re-run on save (`-a` also re-runs solved parts)          |
| `./aoc test [day]`   | run the example                                          |
| `./aoc run [day]`    | run the real input                                       |
| `./aoc submit [day]` | submit the next unsolved part                            |
| `./aoc all`          | re-run every day and compare with the accepted answers   |

`Ctrl+C` cancels a running solution in watch mode; press it again to quit.
`--trace` shows full stack traces. `--warm` (test, run, all) runs a throwaway
query first, so the first part's time does not include about 1.3 s of JVM warm-up.

`./aoc run 1 -i big.txt.gz` runs on another file instead, for stress tests. Its
answers are only printed, never saved or compared. Spark reads the file itself, so
`p.lines` and `p.grid` can exceed driver memory; `p.text`, `p.rows` and `p.blocks`
still load it all into Python. Spark uses every core. A plain text file is read in
parallel, but a `.gz` cannot be split and is read by a single task, so decompress
large inputs first.

## A day folder

Only `solution.py` is committed. Inputs and puzzle text may not be
[redistributed](https://adventofcode.com/about), so the rest is gitignored.

| file            | holds                                                  |
| --------------- | ------------------------------------------------------ |
| `solution.py`   | `part1(p)` and `part2(p)`                              |
| `input.txt`     | your puzzle input                                      |
| `example.txt`   | the example input                                      |
| `example2.txt`  | add by hand if part 2 has a different example          |
| `expected.toml` | example answers                                        |
| `state.json`    | accepted, rejected and last computed answers           |

The example and its answer are guessed from the puzzle page. If a test fails
oddly, check those two files first.

## Writing a solution

`p` gives you the input in a few shapes. Positions are 0-based.

| attribute  | is                                                           |
| ---------- | ------------------------------------------------------------ |
| `p.lines`  | DataFrame `(i, line)`                                        |
| `p.grid`   | DataFrame `(r, c, ch)`                                       |
| `p.blocks` | DataFrame `(block, i, line)`, split on blank lines           |
| `p.rows`   | list of strings                                              |
| `p.text`   | the raw string                                               |
| `p.spark`  | the SparkSession                                             |
| `p.is_example` | `True` on the example, for puzzles with other constants  |

Return a value, or a DataFrame with exactly one row and column. Return `None` for
"not written yet".

```python
def part1(p: Puzzle):
    return p.lines.select(F.col("line").cast("long").alias("n")).agg(F.sum("n"))
```

[examples/techniques.py](examples/techniques.py) has a worked example per shape
on small made-up inputs: parsing lines, windows over `i`, grouping blocks,
neighbour joins on the grid, a breadth-first search loop, `p.spark` for
generated data and SQL, and `p.is_example`. Run them with
`uv run python -m examples.techniques`.

Set `AOC_SPARK_UI=1` to get the Spark UI while a command is running.
