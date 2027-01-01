"""Exercise fail-closed CI selection, including Git rename and truncation cases."""
from contextlib import redirect_stdout
import io
import os
from pathlib import Path
import runpy
import subprocess
import tempfile
from unittest.mock import patch
import unittest

from scripts import ci_scope


class ScopeTests(unittest.TestCase):
    def test_unknowns_and_adversarial_names_run_runtime(self):
        good = b"README.md\0docs/ahadb-v1/README.md\0docs/evidence/ahadb-trial-1.json\0"
        with patch.object(ci_scope.subprocess, "run") as run:
            for base in ("", "a" * 39, "0" * 40, "-C", "f" * 40 + "\n"):
                self.assertFalse(ci_scope.docs_only(base))
            run.assert_not_called()
            base = "c" * 40
            for status, data, expected in (
                (0, good, True), (0, b"", False), (0, good[:-1], False),
                (0, b"\0", False), (1, good, False),
                (0, b"docs/ahadb-v1/candidate.md\nother.md\0", False),
                (0, b"\xff.md\0", False), (0, b"docs/upstream/scap.json\0", False),
                (0, b"docs/ahadb-v1/examples.js\0", False),
                (0, good * 400 + b"crates/a.rs\0", False),
                (0, good + b".github/workflows/docs.yml\0", False),
            ):
                run.return_value = subprocess.CompletedProcess([], status, data)
                self.assertIs(ci_scope.docs_only(base), expected)

    def test_actual_git_delta_includes_both_sides_of_rename_and_ignores_untracked(self):
        script = Path(ci_scope.__file__).resolve()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)

            def git(*args):
                return subprocess.check_output(["git", "-C", tmp, *args], text=True).strip()

            def commit():
                git("add", ".")
                git("-c", "user.email=test@example.invalid", "-c", "user.name=test",
                    "commit", "-qm", "fixture", "--no-gpg-sign")
                return git("rev-parse", "HEAD")

            git("init", "-q")
            runtime = root / "runtime.rs"
            runtime.write_text("runtime\n")
            initial = commit()
            runtime.rename(root / "README.md")
            renamed = commit()
            (root / "AGENTS.md").write_text("example\n")
            commit()
            runtime.write_text("untracked\n")
            for base, expected in ((initial, "runtime=true"), (renamed, "runtime=false")):
                output = io.StringIO()
                with patch.dict(os.environ, BASE_SHA=base), redirect_stdout(output):
                    previous = Path.cwd()
                    try:
                        os.chdir(tmp)
                        runpy.run_path(str(script), run_name="__main__")
                    finally:
                        os.chdir(previous)
                self.assertEqual(output.getvalue().strip(), expected)
