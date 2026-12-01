"""Load a solution, run its parts, print the results."""

import os
import sys
import time
import traceback
import types
from decimal import Decimal
from pathlib import Path

from pyspark import cloudpickle
from pyspark.sql import DataFrame

from .days import PARTS, Day, read
from .puzzle import Puzzle
from .spark import get_spark

COLOR = sys.stdout.isatty() and "NO_COLOR" not in os.environ
WATCH_INTERVAL = 0.3


def paint(code: str, text: str) -> str:
    return f"\033[{code}m{text}\033[0m" if COLOR else text


def green(text: str) -> str:
    return paint("32", text)


def red(text: str) -> str:
    return paint("31", text)


def dim(text: str) -> str:
    return paint("2", text)


def load(day: Day) -> types.ModuleType:
    """Execute the solution file fresh, bypassing import and bytecode caches."""
    get_spark()  # module-level code such as @F.udf needs a session
    name = f"aoc_day{day.number:02d}"
    module = types.ModuleType(name)
    module.__file__ = str(day.solution)
    sys.modules[name] = module
    exec(compile(day.solution.read_text(), str(day.solution), "exec"), module.__dict__)
    # Python workers cannot import this module, so UDFs are shipped by value.
    cloudpickle.register_pickle_by_value(module)
    return module


def as_answer(result) -> str | None:
    """Turn whatever a part returned into the string AoC expects."""
    if result is None:
        return None
    if isinstance(result, DataFrame):
        rows = result.take(2)
        if len(rows) != 1 or len(rows[0]) != 1:
            raise ValueError("a returned DataFrame must hold exactly one row and one column")
        result = rows[0][0]
        if result is None:
            raise ValueError("the returned DataFrame holds null")
    if hasattr(result, "item"):  # numpy scalar
        result = result.item()
    if isinstance(result, (float, Decimal)) and result == int(result):
        result = int(result)
    return str(result)


def warm_up() -> None:
    """Run a throwaway query so the first timed part does not pay for JVM warm-up."""
    from pyspark.sql import functions as F

    p = Puzzle(get_spark(), "1\n2\n2\n3")
    counts = p.lines.groupBy(F.col("line").cast("bigint").alias("n")).count()
    as_answer(counts.agg(F.sum(F.col("n") * F.col("count"))))


def solve(
    module, part: int, text: str | None, is_example: bool, path: Path | None = None
) -> tuple[str | None, float]:
    spark = get_spark()
    spark.catalog.clearCache()
    function = getattr(module, f"part{part}")
    start = time.perf_counter()
    answer = as_answer(function(Puzzle(spark, text, is_example, path=path)))
    return answer, time.perf_counter() - start


def line(part: int, kind: str, message: str, seconds: float | None = None) -> None:
    timing = dim(f"  {seconds:.2f}s") if seconds is not None else ""
    print(f"  part {part}  {kind:<8} {message}{timing}")


def run_example(day: Day, module, part: int) -> bool | None:
    """True: go on to the real input. False: wrong. None: part not written yet."""
    text = day.example_for(part)
    if text is None:
        line(part, "example", dim("none saved, skipped"))
        return True
    answer, seconds = solve(module, part, text, is_example=True)
    if answer is None:
        line(part, "example", dim("returns None"))
        return None
    expected = day.expected().get(part)
    if expected is None:
        line(part, "example", f"? {answer}  {dim('(no expected answer)')}", seconds)
        return True
    if answer == expected:
        line(part, "example", green(f"✓ {answer}"), seconds)
        return True
    line(part, "example", red(f"✗ got {answer}, expected {expected}"), seconds)
    return False


def run_input(day: Day, module, part: int) -> bool:
    """False if the answer contradicts what AoC already told us."""
    text = read(day.input)
    if text is None:
        line(part, "input", red(f"missing: ./aoc new {day.number}"))
        return False
    fingerprint = day.fingerprint()
    answer, seconds = solve(module, part, text, is_example=False)
    if answer is None:
        line(part, "input", dim("returns None"))
        return True

    state = day.state()
    key = str(part)
    state["last"][key] = {"answer": answer, "fingerprint": fingerprint}
    day.save_state(state)

    accepted = state["accepted"].get(key)
    if accepted is not None:
        ok = answer == accepted
        verdict = green(f"✓ {answer}") if ok else red(f"✗ got {answer}, accepted was {accepted}")
    elif answer in state["rejected"].get(key, []):
        ok, verdict = False, red(f"✗ {answer} was already rejected")
    else:
        ok, verdict = True, paint("1", f"→ {answer}")
    line(part, "input", verdict, seconds)
    return ok


def run_file(module, part: int, path: Path) -> bool:
    """A custom input: print the answer, compare it with nothing, save nothing."""
    answer, seconds = solve(module, part, None, is_example=False, path=path)
    line(part, path.name, dim("returns None") if answer is None else paint("1", f"→ {answer}"),
         seconds)
    return True


def run_day(
    day: Day,
    parts=PARTS,
    examples: bool = True,
    real: bool = True,
    skip_solved: bool = False,
    full_trace: bool = False,
    warm: bool = False,
    input_file: Path | None = None,
) -> bool:
    print(paint("1", str(day)))
    try:
        module = load(day)
        if warm:
            warm_up()
    except Exception:
        report_error(day, full_trace)
        return False

    passed = True
    for part in parts:
        solved = day.state()["accepted"].get(str(part))
        if skip_solved and solved is not None:
            line(part, "solved", green(f"★ {solved}"))
            continue
        try:
            if input_file is not None:
                run_file(module, part, input_file)
                continue
            outcome = run_example(day, module, part) if examples else True
            if outcome is False:
                passed = False
            elif outcome and real:
                passed &= run_input(day, module, part)
        except Exception:
            report_error(day, full_trace)
            passed = False
    return passed


def report_error(day: Day, full_trace: bool) -> None:
    """The traceback from your code onwards, without pages of JVM stack."""
    if full_trace:
        traceback.print_exc()
        return
    kind, error, trace = sys.exc_info()
    frames = traceback.extract_tb(trace)
    for frame in frames:
        if frame.filename == str(day.solution):
            print(red(f"  {day.solution.name}:{frame.lineno}  {frame.line or ''}"))
    message = "".join(traceback.format_exception_only(kind, error)).rstrip().split("\n")
    message = [m[:300] for m in message if not m.lstrip().startswith(("at ", "... "))]
    if len(message) > 30:
        message = [*message[:15], "[...]", *message[-12:]]
    print("\n".join(f"  {m}" for m in message))
    print(dim("  (--trace for the full stack)"))


def watch(day: Day, **options) -> None:
    """Re-run on every save, keeping one warm SparkSession."""
    watched = (day.solution, day.example, day.example2, day.expected_file, day.input)

    def snapshot():
        return [p.stat().st_mtime_ns if p.exists() else 0 for p in watched]

    print(dim("starting Spark..."))
    get_spark().range(1).count()  # also warms up the JVM
    seen = None
    try:
        while True:
            current = snapshot()
            if current != seen:
                seen = current
                if sys.stdout.isatty():
                    print("\033[2J\033[H", end="")
                try:
                    run_day(day, **options)
                except KeyboardInterrupt:
                    print(red("\n  cancelled"))
                print(dim(f"\nwatching {day.path.name}/ at {time.strftime('%H:%M:%S')}, "
                          "Ctrl+C to stop"))
            time.sleep(WATCH_INTERVAL)
    except KeyboardInterrupt:
        print()
