"""Everything that lives in a day folder."""

import hashlib
import json
import tomllib
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .config import LAST_DAY, ROOT, YEAR

DAYS_DIR = ROOT / "days"
PARTS = (1, 2)


class Day:
    def __init__(self, number: int):
        self.number = number
        self.path = DAYS_DIR / f"day{number:02d}"
        self.solution = self.path / "solution.py"
        self.input = self.path / "input.txt"
        self.example = self.path / "example.txt"
        self.example2 = self.path / "example2.txt"  # only if part 2 has its own
        self.expected_file = self.path / "expected.toml"
        self.state_file = self.path / "state.json"

    def __str__(self) -> str:
        return f"day {self.number:02d}"

    def scaffold(self) -> bool:
        """Create whatever is missing. Never overwrites. True if the solution is new."""
        self.path.mkdir(parents=True, exist_ok=True)
        created = not self.solution.exists()
        if created:
            template = (ROOT / "aoclib" / "template.py").read_text()
            self.solution.write_text(
                template.replace("__DAY__", str(self.number)).replace("__YEAR__", str(YEAR))
            )
        self.example.touch()
        if not self.expected_file.exists():
            self._write_expected({})
        return created

    def example_for(self, part: int) -> str | None:
        own = read(self.example2) if part == 2 else None
        return own or read(self.example)

    def expected(self) -> dict[int, str]:
        """Known example answers, by part."""
        if not self.expected_file.exists():
            return {}
        values = tomllib.loads(self.expected_file.read_text())
        found = {part: str(values.get(f"part{part}", "")).strip() for part in PARTS}
        return {part: value for part, value in found.items() if value}

    def set_expected(self, part: int, value: str) -> None:
        self._write_expected(self.expected() | {part: value})

    def _write_expected(self, values: dict[int, str]) -> None:
        # A JSON string is also a valid TOML string.
        lines = [f"part{p} = {json.dumps(values.get(p, ''))}" for p in PARTS]
        self.expected_file.write_text(
            "# Answers for the example input. Fix by hand if wrong.\n" + "\n".join(lines) + "\n"
        )

    def state(self) -> dict:
        """What is known about the real answers: accepted, rejected, last computed."""
        saved = json.loads(self.state_file.read_text()) if self.state_file.exists() else {}
        return {"accepted": {}, "rejected": {}, "last": {}} | saved

    def save_state(self, state: dict) -> None:
        self.state_file.write_text(json.dumps(state, indent=2) + "\n")

    def fingerprint(self) -> str:
        """Changes when the solution or the input changes."""
        digest = hashlib.sha256()
        for path in (self.solution, self.input):
            digest.update(path.read_bytes() if path.exists() else b"")
            digest.update(b"\0")
        return digest.hexdigest()


def read(path: Path) -> str | None:
    """File contents, or None if the file is missing or blank."""
    text = path.read_text() if path.exists() else ""
    return text if text.strip() else None


def existing_days() -> list[Day]:
    numbers = (int(p.parent.name[3:]) for p in DAYS_DIR.glob("day[0-9][0-9]/solution.py"))
    return [Day(n) for n in sorted(numbers)]


def working_day() -> Day | None:
    """The day whose solution was edited most recently."""
    return max(existing_days(), key=lambda d: d.solution.stat().st_mtime, default=None)


def puzzle_of_today() -> Day | None:
    """Today's puzzle, switching to the next one an hour before it unlocks (00:00 EST)."""
    soon = datetime.now(timezone(timedelta(hours=-5))) + timedelta(hours=1)
    if (soon.year, soon.month) == (YEAR, 12) and soon.day <= LAST_DAY:
        return Day(soon.day)
    return None
