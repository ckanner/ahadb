"""Exercise the actual grouped shell loop with isolated command doubles."""
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import textwrap
import tomllib
import unittest

from scripts import ci_scope

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = (ROOT / ".github/workflows/cloud-execution.yml").read_text()
SCRIPT = textwrap.dedent("          unset ROCKSDB" + WORKFLOW.split(
    "        run: |\n          unset ROCKSDB", 1)[1].split("      - name: Save integration", 1)[0])
FAKE = """#!/bin/bash
set -eu
echo "$PROBE $*" >> "$RUNNER_TEMP/calls"
[[ "$PWD" == "$RUNNER_TEMP/experiments/$PROBE" ]]
[[ "$CARGO_TARGET_DIR" == "$RUNNER_TEMP/"* ]]
if [[ "$2" == clippy && "$MODE" == early && "$PROBE" == fixture-a ]]; then exit 9; fi
[[ "$*" == *--no-fail-fast* ]] || exit 0
[[ "$*" == *--frozen* && "$*" == *--test-threads=1* ]]
if [[ "$PROBE" == fixture-a ]]; then
    if [[ "$MODE" == duplicate ]]; then
        echo 'test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;'
    fi
    if [[ "$MODE" == ignored ]]; then
        echo 'test result: ok. 2 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out;'
    else
        echo 'test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;'
    fi
    if [[ "$MODE" == pipeline ]]; then exit 17; fi
fi
echo 'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;'
"""


class LaneTests(unittest.TestCase):
    def test_inventory_has_one_suite_per_registered_package(self):
        selected = re.findall(r"^              ([a-z][a-z0-9-]+) ([1-9][0-9 ]*)$", WORKFLOW, re.M)
        groups = dict(selected)
        self.assertEqual(len(selected), len(groups))
        self.assertEqual(groups["log-comparison"], "2 1")
        self.assertEqual(groups["owner-cost"], "1")
        files = subprocess.check_output(["git", "ls-files", "experiments/*/Cargo.toml"], cwd=ROOT,
                                        text=True).splitlines()
        names = {Path(name).parent.name for name in files if ci_scope.ATTACHED.fullmatch(name.encode())}
        self.assertEqual(names, set(groups))
        roots = json.loads((ROOT / "contracts/coverage-policy.json").read_text())["research_harness_roots"]
        packages = set()
        for name in names:
            self.assertIn(f"experiments/{name}/tests", roots)
            root = ROOT / "experiments" / name
            pkg = tomllib.loads((root / "Cargo.toml").read_text())["package"]["name"]
            self.assertNotIn(pkg, packages)
            packages.add(pkg)
            self.assertTrue((root / "Cargo.lock").is_file())
        for name in ("transfer-network", "rolling-recovery", "bucket-contract", "service-cluster", "archive-catchup", "hot-outage", "rotation-restart", "archive-spool", "checkpoint-pages", "event-service", "rejoin-network"):
            prefix = f"experiments/{name}".encode()
            self.assertTrue(ci_scope.ATTACHED.fullmatch(prefix + b"/tests/a.rs"))
            self.assertTrue(ci_scope.REGISTRATION.fullmatch(b'    "' + prefix + b'/tests",\n'))
            for path in (b"/build.rs", b"/src/main.rs", b"/.cargo/config.toml", b"/tests/../prod.rs"):
                self.assertIsNone(ci_scope.ATTACHED.fullmatch(prefix + path))
        self.assertIsNone(ci_scope.ATTACHED.fullmatch(b"experiments/import-frozen/tests/a.rs"))

    def run_lane(self, mode, plan="fixture-a 2 1\nfixture-b 1\n"):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            for name in ("fixture-a", "fixture-b", "peer-network", "transfer-network"):
                directory = root / "experiments" / name
                directory.mkdir(parents=True)
                (directory / "Cargo.lock").touch()
            for name in ("cargo", "rustc", "rustup", "sha256sum", "timeout", "git"):
                path = root / name
                default = 'shift\nexec "$@"' if name == "timeout" else "exit 0"
                path.write_text(FAKE if name == "cargo" else "#!/bin/bash\n" + default + "\n")
                path.chmod(0o700)
            env = dict(os.environ, PATH=str(root) + os.pathsep + os.environ["PATH"], SUITES=plan,
                       RUNNER_TEMP=str(root), MODE=mode)
            result = subprocess.run(["bash", "-eo", "pipefail", "-c", SCRIPT], env=env, cwd=root,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=15)
            reports = {p.stem for p in (root / "reports").glob("*.txt")}
            return result, reports

    def test_one_failure_does_not_skip_its_neighbor_or_become_green(self):
        for mode in ("good", "early", "pipeline", "duplicate", "ignored"):
            with self.subTest(mode=mode):
                result, reports = self.run_lane(mode)
                self.assertIn("Attempted 2 probes", result.stdout, result.stdout)
                self.assertIn("fixture-b", reports)
                self.assertEqual(result.returncode == 0, mode == "good", result.stdout)
                self.assertEqual("fixture-a" in reports, mode != "early")

    def test_no_probe_no_marker_or_malformed_plan_is_never_success(self):
        for plan in ("", "../fixture 2", "fixture-b 0", "fixture-b 2", "peer-network 1", "transfer-network 1"):
            result, _ = self.run_lane("good", plan)
            self.assertNotEqual(result.returncode, 0, result.stdout)
