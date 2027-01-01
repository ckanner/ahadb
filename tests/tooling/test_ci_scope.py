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
        header = b":100644 100644 " + b"a" * 40 + b" " + b"b" * 40 + b" M\0"
        good = header + b"README.md\0" + header + b"docs/ahadb-v1/README.md\0"
        with patch.object(ci_scope.subprocess, "run") as run:
            for base in ("", "a" * 39, "0" * 40, "-C", "f" * 40 + "\n"):
                self.assertFalse(ci_scope.docs_only(base))
            run.assert_not_called()
            base = "c" * 40
            for status, data, expected in (
                (0, good, True), (0, header + b"docs/evidence/ahadb-run.json\0", True),
                (0, header + b"AGENTS.md\0", False),
                (0, good.replace(b"100644", b"000000"), False),
                (0, good.replace(b"100644", b"120000"), False),
                (0, good.replace(b"100644", b"100755"), False),
                (0, good.replace(b"100644", b"160000"), False),
                (0, good.replace(b" M", b" X"), False), (0, b"", False), (0, good[:-1], False),
                (0, b"\0", False), (1, good, False),
                (0, header + b"docs/ahadb-v1/candidate.md\nother.md\0", False),
                (0, header + b"\xff.md\0", False), (0, header + b"docs/upstream/scap.json\0", False),
                (0, header + b"docs/ahadb-v1/examples.js\0", False),
                (0, good * 400 + header + b"crates/a.rs\0", False),
                (0, good + header + b".github/workflows/docs.yml\0", False),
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
            (root / "CONTRIBUTING.md").write_text("example\n")
            normal = commit()
            (root / "SECURITY.md").symlink_to("README.md")
            commit()
            self.assertEqual(git("ls-files", "-s", "SECURITY.md").split()[0], "120000")
            link = git("rev-parse", "HEAD")
            (root / "SECURITY.md").unlink()
            commit()
            runtime.write_text("untracked\n")
            for base, expected in ((initial, "runtime=true"), (renamed, "runtime=false"),
                                   (link, "runtime=true"), (normal, "runtime=true")):
                output = io.StringIO()
                with patch.dict(os.environ, BASE_SHA=base), redirect_stdout(output):
                    previous = Path.cwd()
                    try:
                        os.chdir(tmp)
                        runpy.run_path(str(script), run_name="__main__")
                    finally:
                        os.chdir(previous)
                self.assertEqual(output.getvalue().strip(), expected)
