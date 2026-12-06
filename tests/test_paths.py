"""Paths must resolve from both checkout and notebook working directories."""

import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from session_scoring.config import project_path, project_root


class ProjectPathTests(unittest.TestCase):
    def test_notebook_and_archive_working_directories(self):
        root = project_root()
        previous = Path.cwd()
        try:
            for directory in [root, root / "notebooks", root / "notebooks/archive"]:
                os.chdir(directory)
                self.assertEqual(project_root(), root)
                self.assertEqual(project_path("sessions_train.csv"), root / "sessions_train.csv")
        finally:
            os.chdir(previous)

    def test_relative_root_override(self):
        root = project_root()
        previous = Path.cwd()
        try:
            os.chdir(root / "notebooks")
            with patch.dict(os.environ, {"SESSION_SCORING_ROOT": ".."}):
                self.assertEqual(project_root(), root)
        finally:
            os.chdir(previous)

    def test_invalid_root_override_fails_clearly(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch.dict(os.environ, {"SESSION_SCORING_ROOT": directory}):
                with self.assertRaises(FileNotFoundError):
                    project_root()


if __name__ == "__main__":
    unittest.main()
