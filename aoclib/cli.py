import argparse
import os
import shlex
import subprocess
import sys
import time
import webbrowser
from datetime import datetime, timezone
from pathlib import Path

from . import runner, site
from .config import LAST_DAY, setting
from .days import PARTS, Day, existing_days, puzzle_of_today, read, working_day
from .runner import dim, green, red


def prepare(day: Day) -> None:
    """Scaffold a day and download whatever is available and still missing."""
    if day.scaffold():
        print(f"created {day.path.relative_to(day.path.parent.parent)}/")
    unlock = site.unlock_time(day.number)
    if datetime.now(timezone.utc) < unlock:
        print(f"{day} unlocks {unlock.astimezone():%a %d %b %H:%M}")
        return
    try:
        if not read(day.input):
            site.fetch_input(day)
            print("downloaded input.txt")
    except site.SiteError as error:
        print(red(str(error)))
    try:
        if not read(day.example) or len(day.expected()) < len(PARTS):
            for note in site.sync_page(day):
                print(note)
    except site.SiteError as error:
        print(red(str(error)))


def wait_for_unlock(day: Day) -> None:
    unlock = site.unlock_time(day.number)
    waited = False
    while (left := (unlock - datetime.now(timezone.utc)).total_seconds()) > 0:
        hours, rest = divmod(int(left), 3600)
        print(f"\r{day} unlocks in {hours:02d}:{rest // 60:02d}:{rest % 60:02d} ", end="",
              flush=True)
        waited = True
        time.sleep(min(left, 1))
    if waited:
        time.sleep(2)  # leave room for clock differences
        print()


def start(day: Day, options: argparse.Namespace) -> None:
    day.scaffold()
    if editor := setting("AOC_EDITOR"):
        subprocess.run([*shlex.split(editor), str(day.solution)], check=False)
    wait_for_unlock(day)
    prepare(day)
    if not options.no_open:
        webbrowser.open(site.url(day.number))
    runner.watch(day, skip_solved=True, full_trace=options.trace)


def submit(day: Day, part: int | None, trace: bool) -> bool:
    state = day.state()
    part = part or next((p for p in PARTS if str(p) not in state["accepted"]), None)
    if part is None:
        print(green(f"{day} is already complete"))
        return True
    key = str(part)
    if key in state["accepted"]:
        print(green(f"part {part} already solved: {state['accepted'][key]}"))
        return True

    # Reuse the last computed answer, unless the code or input changed since.
    last = state["last"].get(key)
    if not last or last["fingerprint"] != day.fingerprint():
        if not runner.run_day(day, parts=(part,), full_trace=trace):
            print(red("not submitting"))
            return False
        state = day.state()
        last = state["last"].get(key)
        if not last or last["fingerprint"] != day.fingerprint():
            print(red("no answer to submit"))
            return False

    answer = last["answer"]
    if answer in state["rejected"].get(key, []):
        print(red(f"{answer} was already rejected, not submitting it again"))
        return False

    print(f"submitting {day} part {part}: {answer}")
    verdict, message = site.submit(day, part, answer)
    print((green if verdict == "correct" else red)(message))

    if verdict == "wrong":
        state["rejected"].setdefault(key, []).append(answer)
        day.save_state(state)
    elif verdict == "correct":
        state["accepted"][key] = answer
        day.save_state(state)
    if verdict in ("correct", "level"):
        for note in site.sync_page(day):
            print(note)
        if part == 1:
            print(f"part 2: {site.url(day.number)}#part2")
    return verdict == "correct"


def run_all(trace: bool, warm: bool) -> bool:
    days = existing_days()
    if not days:
        print("no days yet")
        return True
    if warm:
        runner.warm_up()
    start_time = time.perf_counter()
    results = [runner.run_day(day, examples=False, full_trace=trace) for day in days]
    summary = f"{sum(results)}/{len(results)} days ok in {time.perf_counter() - start_time:.1f}s"
    print((green if all(results) else red)(summary))
    return all(results)


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(prog="./aoc", description="Advent of Code runner")
    commands = root.add_subparsers(dest="command", required=True, metavar="command")

    def command(name: str, help_text: str, day: bool = True, part: bool = False):
        sub = commands.add_parser(name, help=help_text, description=help_text)
        if day:
            sub.add_argument("day", type=int, nargs="?", choices=range(1, LAST_DAY + 1),
                             metavar="day", help=f"1-{LAST_DAY}")
        if part:
            sub.add_argument("-p", "--part", type=int, choices=PARTS)
        sub.add_argument("--trace", action="store_true", help="full stack traces")
        return sub

    def warmable(sub: argparse.ArgumentParser) -> None:
        sub.add_argument("--warm", action="store_true",
                         help="warm up Spark first so part timings exclude JVM warm-up")

    sub = command("start", "set up today's puzzle, wait for unlock, open it, watch")
    sub.add_argument("--no-open", action="store_true", help="do not open the browser")
    command("new", "create a day folder and download input and example")
    sub = command("watch", "re-run on every save with a warm Spark session")
    sub.add_argument("-a", "--all-parts", action="store_true", help="also re-run solved parts")
    warmable(command("test", "run the example input", part=True))
    sub = command("run", "run the real input", part=True)
    warmable(sub)
    sub.add_argument("-i", "--input", type=Path, metavar="FILE",
                     help="run on this file instead (.gz works); answers are not saved")
    command("submit", "submit the next unsolved part", part=True)
    warmable(command("all", "run every day on its real input and check accepted answers",
                     day=False))
    return root


def pick_day(command: str, number: int | None) -> Day:
    if number:
        day = Day(number)
    elif command in ("start", "new"):
        day = puzzle_of_today() or working_day()
    else:
        day = working_day()
    if day is None:
        sys.exit(f"which day? ./aoc {command} 1")
    if command not in ("start", "new") and not day.solution.exists():
        sys.exit(f"{day} does not exist yet: ./aoc new {day.number}")
    return day


def main() -> None:
    options = parser().parse_args()
    ok = True
    try:
        if options.command == "all":
            ok = run_all(options.trace, options.warm)
        else:
            day = pick_day(options.command, options.day)
            parts = (options.part,) if getattr(options, "part", None) else PARTS
            match options.command:
                case "start":
                    start(day, options)
                case "new":
                    prepare(day)
                    print(dim(site.url(day.number)))
                case "watch":
                    runner.watch(day, skip_solved=not options.all_parts,
                                 full_trace=options.trace)
                case "test":
                    ok = runner.run_day(day, parts, real=False, full_trace=options.trace,
                                        warm=options.warm)
                case "run":
                    if options.input:
                        options.input = Path(os.environ.get("AOC_CWD", ".")) / options.input
                        if not options.input.is_file():
                            sys.exit(f"no such file: {options.input}")
                    ok = runner.run_day(day, parts, examples=False, full_trace=options.trace,
                                        warm=options.warm, input_file=options.input)
                case "submit":
                    ok = submit(day, options.part, options.trace)
    except site.SiteError as error:
        sys.exit(red(str(error)))
    except KeyboardInterrupt:
        sys.exit(130)
    sys.exit(0 if ok else 1)
