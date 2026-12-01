# Agent instructions

Advent of Code 2026 solved in PySpark. 12 days, two parts each. Python 3.12, uv,
local Spark 4. User-facing usage is in [README.md](README.md).

## Rules

- **Do not solve puzzles unless asked.** Solving them is the point, and Advent of
  Code asks people not to have AI do it. Helping with tooling, explaining Spark,
  reviewing or debugging code that was written, and answering the question asked
  are all fine. A request for help with an error is not a request for a solution.
- **Never commit puzzle inputs, examples or puzzle text**, including as comments,
  docstrings, test fixtures or string literals in code. The repo is public. Do not
  loosen the `days/*/*` rule in `.gitignore`.
- **Never read or print `.env`.** It holds the session cookie.
- **Do not contact adventofcode.com unless asked.** `./aoc start`, `new` and
  `submit` do. `test`, `run`, `watch` and `all` are offline. Never submit an answer
  on your own, never add retry loops, and keep caching so nothing is fetched twice.

## Commands

```bash
./aoc test 3        # example input, exit code 1 on mismatch
./aoc run 3 -p 2    # real input, one part
./aoc run 3 -i f.gz # another input file, answers not saved
./aoc all           # regression check across all days
```

`watch` and `start` run until interrupted: do not use them in a non-interactive
shell. Each command pays about 4 seconds of Spark startup.

## Layout

```
aoc                    shell entry point: uv sync, then python -m aoclib
aoclib/cli.py          argument parsing and commands
aoclib/runner.py       load a solution, run parts, report, watch
aoclib/site.py         all HTTP and HTML parsing
aoclib/days.py         day folder files and state
aoclib/puzzle.py       the Puzzle object passed to solutions
aoclib/spark.py        SparkSession settings
aoclib/template.py     new solution.py (__DAY__ and __YEAR__ are replaced)
days/dayNN/            solution.py is tracked, everything else is ignored
examples/techniques.py worked examples of each Puzzle shape, made-up inputs only
```

## Solutions

`solution.py` defines `part1(p: Puzzle)` and `part2(p: Puzzle)`. Return a value,
a one-cell DataFrame, or `None` if not implemented. See `Puzzle` for the input
shapes. Keep each day self-contained; move a helper into `aoclib` only once two
days need it. Do not run Spark actions at module level.

## PySpark guidance

- Prefer built-in functions and higher-order functions (`aggregate`, `transform`,
  `sequence`, `explode`) over Python UDFs.
- Row order is undefined. Order by the `i`, `r` and `c` columns, never assume it.
- A window without `partitionBy` runs on one partition. That is fine at this size.
- Iterative loops must truncate lineage with `localCheckpoint()` each round, or
  plans grow until planning dominates. Expect about 0.1 s per round at best.
- Recursive CTEs work through `p.spark.sql("with recursive ...", t=p.lines)`.
  The depth limit is raised; the 1,000,000 row limit is not
  (`spark.sql.cteRecursionRowLimit`).
- ANSI mode is on: bad casts and integer overflow raise. Use `decimal(38,0)` for
  very large results, and `try_cast` when a value may not parse.
- Plain Python is acceptable for inherently sequential work (search with a priority
  queue, long simulations, backtracking). Say why in a short comment.

## Changing the tooling

Keep it small: standard library plus PySpark, no new dependencies or frameworks
without a reason. There is no test suite for `aoclib`; verify changes by running
the commands on a throwaway day folder with made-up data, and do not use a real
session to test HTTP code.
