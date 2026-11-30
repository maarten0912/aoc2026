import os
from pathlib import Path

YEAR = 2026
LAST_DAY = 12
ROOT = Path(__file__).resolve().parent.parent


def setting(name: str) -> str:
    """An environment variable, falling back to the .env file in the repo root."""
    if name in os.environ:
        return os.environ[name].strip()
    env_file = ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            key, separator, value = line.partition("=")
            if separator and key.strip() == name:
                return value.strip().strip("\"'")
    return ""
