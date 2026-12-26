"""The first published release is 2.0.0. Append records oldest first."""
import json
from pathlib import Path


def next_version(previous, kind):
    major, minor, patch = previous
    return {
        "major": (major + 1, 0, 0),
        "minor": (major, minor + 1, 0),
        "patch": (major, minor, patch + 1),
    }[kind]


def history():
    records = json.loads(Path(__file__).with_suffix(".json").read_text(encoding="utf-8"))
    version = (1, 0, 0)
    for entry in records:
        version = next_version(version, entry["kind"])
        entry["version"] = ".".join(map(str, version))
    return records[::-1]


RELEASES = history()
