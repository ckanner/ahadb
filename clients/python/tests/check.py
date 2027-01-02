"""Run the Python unit profile alone and compare exact per-file counters."""
import ast
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def verify(report):
    expected = {p.relative_to(ROOT).as_posix() for p in (ROOT / "src").rglob("*.py")}
    require(expected and set(report["files"]) == expected, "missing or unexpected module")
    require(report["meta"]["branch_coverage"] is True, "missing branch map")
    for path, data in report["files"].items():
        source = ROOT / path
        require(source.is_file() and not source.is_symlink(), "bad source")
        tree = ast.parse(source.read_text(encoding="utf-8"))
        count = sum(isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) for node in ast.walk(tree))
        functions = {name: obj for name, obj in data["functions"].items() if name}
        require(count > 0 and count == len(functions), "missing function map")
        for item in (data, *functions.values()):
            s = item["summary"]
            require(0 < s["num_statements"] == s["covered_lines"] and
                    not (item["missing_lines"] or item["excluded_lines"] or item["missing_branches"]),
                    "uncovered or excluded source")
        s = data["summary"]
        require(0 < s["num_branches"] == s["covered_branches"], "uncovered branches")
        print(path, "statements", s["covered_lines"], "branches", s["covered_branches"], "functions", count)


with tempfile.TemporaryDirectory(prefix="ahadb-python-unit-") as output:
    env = dict(os.environ, PYTHONPATH=str(ROOT / "src"), COVERAGE_FILE=str(Path(output) / "profile"))
    for command in [
        ["run", "--branch", "--source=src", "-m", "unittest", "discover", "-s", "tests"],
        ["report", "--show-missing", "--fail-under=100"],
        ["json", "-o", str(Path(output) / "unit.json")],
    ]:
        subprocess.run([sys.executable, "-B", "-m", "coverage", *command], cwd=ROOT,
                       env=env, timeout=30, check=True)
    verify(json.loads((Path(output) / "unit.json").read_text(encoding="utf-8")))
