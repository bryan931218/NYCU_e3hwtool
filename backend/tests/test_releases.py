"""User-facing versions and release screenshots."""
from datetime import date
from pathlib import Path
import unittest

from e3_tracker.assignments.releases import RELEASES, next_version
from e3_tracker.platform.paths import FRONTEND_ROOT


class ReleaseTests(unittest.TestCase):
    def test_semantic_versions(self):
        self.assertEqual(next_version((2, 3, 4), "patch"), (2, 3, 5))
        self.assertEqual(next_version((2, 3, 4), "minor"), (2, 4, 0))
        self.assertEqual(next_version((2, 3, 4), "major"), (3, 0, 0))
        self.assertEqual(RELEASES[-1]["version"], "1.0.0")
        self.assertEqual(next_version((1, 0, 0), "patch"), (1, 0, 1))
        self.assertEqual(next_version((1, 0, 0), "minor"), (1, 1, 0))
        self.assertEqual(next_version((1, 0, 0), "major"), (2, 0, 0))

    def test_notes_and_images(self):
        last = date.min
        for entry in reversed(RELEASES):
            published = date.fromisoformat(entry["date"])
            self.assertGreaterEqual(published, last)
            last = published
            self.assertTrue(entry["title"].strip() and entry["summary"].strip() and entry["changes"])
            if entry["kind"] == "major":
                self.assertTrue(any(change.get("image") for change in entry["changes"]))
            for change in entry["changes"]:
                self.assertTrue(change["title"].strip() and change["text"].strip())
                if "image" in change:
                    name = change["image"]
                    self.assertEqual(Path(name).name, name)
                    self.assertIn(Path(name).suffix, {".png", ".jpg", ".webp"})
                    file = FRONTEND_ROOT / "assignments/static/releases" / entry["version"] / name
                    self.assertGreater(file.stat().st_size, 0)
