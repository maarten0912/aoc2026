"""Talking to adventofcode.com. Fetch only what is missing, and never in a loop."""

import html
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

from .config import YEAR, setting
from .days import PARTS, Day, read

ARTICLE = re.compile(r'<article class="day-desc[^"]*">(.*?)</article>', re.S)
CODE_BLOCK = re.compile(r"<pre><code>(.*?)</code></pre>", re.S)
HIGHLIGHT = re.compile(r"<code><em>([^<]+)</em></code>|<em><code>([^<]+)</code></em>")
SOLVED = re.compile(r"Your puzzle answer was <code>(.*?)</code>")

_last_request = 0.0


class SiteError(Exception):
    pass


def url(day: int, suffix: str = "") -> str:
    return f"https://adventofcode.com/{YEAR}/day/{day}{suffix}"


def unlock_time(day: int) -> datetime:
    return datetime(YEAR, 12, day, 5, tzinfo=timezone.utc)  # midnight EST


def _request(address: str, form: dict | None = None) -> str:
    global _last_request
    contact = setting("AOC_CONTACT")
    agent = f"aoc-runner ({contact})" if contact else "aoc-runner"
    body = urllib.parse.urlencode(form).encode() if form else None
    request = urllib.request.Request(address, body, {"User-Agent": agent})
    if session := setting("AOC_SESSION"):
        request.add_unredirected_header("Cookie", f"session={session}")

    time.sleep(max(0.0, _last_request + 1 - time.monotonic()))
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.read().decode()
    except urllib.error.HTTPError as error:
        reason = {
            404: "not available (is the puzzle unlocked?)",
            400: "rejected: check AOC_SESSION in .env",
            500: "rejected: check AOC_SESSION in .env",
        }.get(error.code, "request failed")
        raise SiteError(f"HTTP {error.code}, {reason}: {address}") from None
    except urllib.error.URLError as error:
        raise SiteError(f"could not reach adventofcode.com: {error.reason}") from None
    finally:
        _last_request = time.monotonic()


def _text(fragment: str) -> str:
    return html.unescape(re.sub(r"<[^>]+>", "", fragment))


def fetch_input(day: Day) -> None:
    if not setting("AOC_SESSION"):
        raise SiteError(f"no AOC_SESSION in .env: paste your input into {day.input}")
    day.input.write_text(_request(url(day.number, "/input")))


def parse_page(page: str) -> list[tuple[list[str], str | None]]:
    """Per unlocked part: its code blocks and its (guessed) example answer."""
    parts = []
    for article in ARTICLE.findall(page):
        blocks = [_text(block) for block in CODE_BLOCK.findall(article)]
        highlights = [html.unescape(a or b).strip() for a, b in HIGHLIGHT.findall(article)]
        parts.append((blocks, highlights[-1] if highlights else None))
    return parts


def sync_page(day: Day) -> list[str]:
    """Fill in missing example data and solved answers from the puzzle page.

    The example is the first code block of part 1 and each expected answer is the
    last highlighted value of that part. Both are guesses, so say what was taken.
    """
    page = _request(url(day.number))
    parts = parse_page(page)
    notes = []

    if parts and parts[0][0] and not read(day.example):
        day.example.write_text(parts[0][0][0])
        notes.append("example.txt filled from the puzzle page, give it a quick look")

    for part, (blocks, answer) in zip(PARTS, parts):
        if answer and part not in day.expected():
            day.set_expected(part, answer)
            notes.append(f"expected part {part} example answer: {answer} (guess)")
        if part == 2 and blocks and not read(day.example2):
            notes.append("if part 2 has a new example, save it as example2.txt")

    state = day.state()
    for part, answer in zip(PARTS, SOLVED.findall(page)):
        state["accepted"][str(part)] = html.unescape(answer)
    day.save_state(state)
    return notes


def submit(day: Day, part: int, answer: str) -> tuple[str, str]:
    """Returns (verdict, message): correct, wrong, wait, level or unknown."""
    page = _request(url(day.number, "/answer"), {"level": part, "answer": answer})
    article = re.search(r"<article>(.*?)</article>", page, re.S)
    message = " ".join(_text(article.group(1) if article else page).split())
    message = message.split(" [Return to")[0][:400]
    for marker, verdict in (
        ("That's the right answer", "correct"),
        ("That's not the right answer", "wrong"),
        ("You gave an answer too recently", "wait"),
        ("solving the right level", "level"),
    ):
        if marker in message:
            return verdict, message
    return "unknown", message
