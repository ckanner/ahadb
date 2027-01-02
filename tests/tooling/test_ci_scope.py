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
                self.assertEqual(ci_scope.select(base), ci_scope.FULL)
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
                self.assertEqual(ci_scope.select(base), ci_scope.Runs(False, False, False) if expected else ci_scope.FULL)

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
                flag = expected.split("=")[1]
                self.assertEqual(output.getvalue().splitlines(), [expected, f"legacy={flag}", f"native={flag}"])

    def test_other_workspaces_do_not_skip_combined_coverage_or_mixed_legacy_changes(self):
        header = b":100644 100644 " + b"a" * 40 + b" " + b"b" * 40 + b" M\0"
        def run(*names):
            data = b"".join(header + name + b"\0" for name in names)
            with patch.object(ci_scope.subprocess, "run", return_value=subprocess.CompletedProcess([],0,data)):
                return ci_scope.select("f"*40)
        cloud = b"crates/cloud/decision/src/lib.rs"
        doc = b"docs/ahadb-v1/decision.md"
        case = b"experiments/mesh-pg-reference/schema.sql"
        old = b"crates/ahadb-sql/src/lib.rs"
        for valid in (cloud, b"crates/cloud/coverage-policy.json", b"crates/cloud/raft-io/src/tests.rs",
                      b"crates/cloud/checkpoint/README.md",b"experiments/raft-io-restart/tests/restart.rs",
                      b"experiments/consensus-network/tests/support/router.rs",b"experiments/owner-cost/Cargo.lock",
                      b"experiments/gateway-network/README.md", b"dev/environment/README.md",
                      b"experiments/event-outbox/tests/native.rs", b"experiments/peer-network/Cargo.lock",
                      b"experiments/events-restart/tests/restore.rs", *ci_scope.ISOLATED):
            self.assertEqual(run(doc,valid), ci_scope.Runs(True,False,False))
        files = subprocess.check_output(
            ["git", "ls-files", "-z", "--", "clients"], cwd=Path(__file__).resolve().parents[2],
        ).rstrip(b"\0").split(b"\0")
        self.assertIn(b"clients/node/src/client.js", files)
        self.assertIn(b"clients/python/src/ahadb_cloud.py", files)
        self.assertIn(b"clients/node/src/events.js", files)
        self.assertIn(b"clients/python/src/_ahadb_events.py", files)
        self.assertIn(b"clients/python/tests/test_events.py", files)
        self.assertIn(b"clients/interop/events.py", files)
        self.assertIn(b"clients/interop/events.mjs", files)
        workflow = (Path(__file__).resolve().parents[2] / ".github/workflows/clients.yml").read_text()
        self.assertNotIn("needs.select", workflow)
        self.assertIn("  pull_request:\n", workflow)
        self.assertIn("  push:\n    branches: [main]", workflow)
        self.assertIn("python -B clients/python/tests/check.py", workflow)
        self.assertIn("node clients/node/test/coverage.js", workflow)
        self.assertIn("python -B clients/interop/run.py", workflow)
        self.assertIn("python -B clients/interop/cluster.py", workflow)
        self.assertIn("python -B clients/interop/rolling.py", workflow)
        self.assertIn(b"clients/interop/attested.py", files)
        self.assertIn(b"clients/interop/attested.mjs", files)
        self.assertIn("python -B clients/interop/attested.py", workflow)
        self.assertEqual(workflow.count("grep -Fx 'ATTESTED mixed_voters=3 attempts=12 denied=12 received=0 commits=0'"), 1)
        self.assertEqual(workflow.count("grep -Fx 'ATTESTED rejected=4 wrong_approval=1 wrong_signer=1 wrong_revision=1 damaged_proof=1'"), 1)
        self.assertEqual(workflow.count("grep -Fx 'ATTESTED voters=3 offline_signer=1 floor=225 donor_signatures=2 installed_signatures=3'"), 1)
        self.assertEqual(workflow.count("grep -Fx 'ATTESTED repaired_leader=1 originals=262 last_version=263 graceful=2'"), 1)
        self.assertIn("python -B clients/interop/events.py", workflow)
        self.assertEqual(workflow.count("grep -Fx 'EVENTS voters=3 non_seed_owner=1 sdk_writes=4 dimensions=512,1536 tenants=2'"), 1)
        self.assertEqual(workflow.count("grep -Fx 'HANDOFF killed=3 reopened=2 receipts=4 missed=1 cancelled=1 frozen=4 deleted=1 fresh=1'"), 1)
        self.assertEqual(workflow.count("grep -Fx 'CONTENT voters=3 projects=1 mixed_groups=2 sdk_writes=2 replaced=1 stale_hits=0 receipts=2 gated=3'"), 1)
        self.assertIn("build --frozen --manifest-path crates/cloud/Cargo.toml --bin ahadb-node", workflow)
        self.assertEqual(run(doc,*files), ci_scope.Runs(False,False,False))
        self.assertEqual(run(*files,cloud), ci_scope.Runs(True,False,False))
        self.assertEqual(run(*files,old), ci_scope.FULL)
        service = subprocess.check_output(
            ["git", "ls-files", "-z", "--", "experiments/mesh-stop", "experiments/mesh-workspace", "experiments/mesh-session-live", "experiments/mesh-events"],
            cwd=Path(__file__).resolve().parents[2],
        ).rstrip(b"\0").split(b"\0")
        self.assertIn(b"experiments/mesh-session-live/worker.py", service)
        self.assertEqual(run(b"experiments/mesh-session-live/unknown.py"), ci_scope.FULL)
        self.assertIn(b"experiments/mesh-workspace/handoff.py", service)
        self.assertEqual(run(b"experiments/mesh-workspace/unknown.py"), ci_scope.FULL)
        self.assertIn(b"experiments/mesh-stop/online.py", service)
        self.assertEqual(run(b"experiments/mesh-stop/unknown.py"), ci_scope.FULL)
        self.assertIn(b"experiments/mesh-events/rehearsal.py", service)
        self.assertEqual(run(*service), ci_scope.Runs(False,False,False))
        self.assertEqual(run(*service,old), ci_scope.FULL)
        self.assertEqual(run(b"experiments/mesh-events/unknown.py"), ci_scope.FULL)
        pg = (Path(__file__).resolve().parents[2] / ".github/workflows/cloud-native.yml").read_text().split("\n  postgres:\n")[1]
        self.assertNotIn("needs: select", pg)
        self.assertNotIn("    if:", pg.split("    steps:")[0])
        self.assertIn("build --frozen --manifest-path crates/cloud/Cargo.toml --bin ahadb-node", pg)
        self.assertIn("python -B experiments/mesh-session-live/run.py service", pg)
        self.assertIn("replies=9 events=8 effects=4 SIGKILL=5 reverse=5 resumed=1", pg)
        self.assertIn("python -B experiments/mesh-workspace/run.py private", pg)
        self.assertIn("guards=4 returned_epoch=4 revisions=5 pairs=4 role_checks=60", pg)
        self.assertIn("python -B experiments/mesh-stop/run.py service", pg)
        self.assertIn("python -B experiments/mesh-stop/run.py isolation", pg)
        self.assertIn("ISOLATION wrong_boot=6 recovered=2 unlike_votes=2 same_mode_cut=1", pg)
        self.assertIn("cut=5 rows=4 terminal=7 race_cancelled=1", pg)
        self.assertIn("python -B experiments/mesh-events/run.py service", pg)
        self.assertIn("owner_change=1 originals=9 events=9 reverse=2 resumed=1", pg)
        migration = subprocess.check_output(
            ["git", "ls-files", "-z", "--", "experiments/mesh-migration"],
            cwd=Path(__file__).resolve().parents[2],
        ).rstrip(b"\0").split(b"\0")
        self.assertIn(b"experiments/mesh-migration/.npmrc", migration)
        self.assertIn(b"experiments/mesh-migration/migration.test.mjs", migration)
        for native in (*migration, case, b"crates/cloud/Cargo.lock", b"crates/cloud/owner/Cargo.toml",
                       b"crates/cloud/rust-toolchain.toml", b"experiments/turso-boundary/tests/observe/mod.rs",
                       b"experiments/mesh-acceptance/fixture.mjs", b"experiments/raft-durability/Cargo.toml"):
            self.assertEqual(run(native),ci_scope.Runs(True,False,True))
            self.assertEqual(run(native,cloud,doc),ci_scope.Runs(True,False,True))
            self.assertEqual(run(cloud,doc,native),ci_scope.Runs(True,False,True))
        for unsafe in (b"experiments/mesh-migration/unknown.mjs", old, b"Cargo.lock", b"AGENTS.md", b"contracts/coverage-policy.json",
                       b"crates/cloud/build.rs", b"crates/cloud/.cargo/config.toml",
                       b"crates/cloud/a/src/../../x.rs", b"experiments/mesh-acceptance/vendor/arbitrary.mjs",
                       b"experiments/raft-durability/src/lib.rs", b"scripts/ci_scope.py",b"experiments/owner-cost/src/lib.rs",
                       b"experiments/unknown/tests/example.rs",b"experiments/gateway-network/build.rs",
                       b"clients/node/build.rs",b"clients/python/src/extra.py", b"clients/node/src/client.js.bak",
                       b"clients/interop/../worker.py", b"clients/interop/cluster_fixture.mjs", b"sdk/node/test/check-coverage.mjs",
                       b"clients/interop/events.py.js", b"clients/interop/events.js",
                       b".github/workflows/clients.yml",
                       b".github/workflows/change-scope.yml",b"dev/environment/validate.sh", b"dev/environment/README.md.py",
                       b".github/workflows/cloud-native.yml", b"crates/cloud2/x/src/y.rs",
                       b"crates/cloud/decision/src/x.rs\nREADME.md", b"crates/cloud/n/src/\xff.rs"):
            self.assertEqual(run(cloud,case,unsafe),ci_scope.FULL)
            self.assertEqual(run(unsafe,doc,case),ci_scope.FULL)

    def test_cloud_registration_is_a_byte_exact_insertion(self):
        anchor = ci_scope.ANCHOR
        one = b'    "experiments/raft-io-restart/tests",\n'
        two = b'    "experiments/checkpoint-restart/tests",\n'
        old = b'{\n  "required_percent": 100,\n  "research_harness_roots": [\n' + anchor + b'  ]\n}\n'
        new = old.replace(anchor, one + two + anchor)
        raw = b":100644 100644 " + b"a" * 40 + b" " + b"b" * 40 + b" M\0contracts/coverage-policy.json\0"

        def delta(before, after, rc=0):
            ok = lambda content: subprocess.CompletedProcess([], 0, content)
            with patch.object(ci_scope.subprocess, "run", side_effect=[ok(raw),ok(before),
                              subprocess.CompletedProcess([],rc,after)]):
                return ci_scope.select("a"*40)

        self.assertEqual(delta(old,new),ci_scope.Runs(True,False,False))
        self.assertEqual(delta(old,new,1),ci_scope.FULL)
        for bad in (old, new + b" ",new.replace(b"100",b"99"),new.replace(two,one),
                    new.replace(two,b'    "crates/cloud/decision",\n'),
                    new.replace(anchor,anchor*2),new.replace(one,one.rstrip()),b""):
            self.assertEqual(delta(old,bad),ci_scope.FULL)
        self.assertEqual(delta(new,new.replace(anchor,one+anchor)),ci_scope.FULL)
        self.assertEqual(delta(new,old),ci_scope.FULL)

        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            def git(*args):
                return subprocess.check_output(["git",*args],cwd=root,text=True).strip()
            git("init","-q")
            folder=root/"contracts"
            folder.mkdir()
            previous=Path.cwd()
            try:
                os.chdir(tmp)
                for data in (old,new):
                    (folder/"coverage-policy.json").write_bytes(data)
                    git("add","contracts")
                    git("-c","user.name=test","-c","user.email=tests@example.invalid","commit",
                        "--no-gpg-sign","-qm","fixture")
                self.assertEqual(ci_scope.select(git("rev-parse","HEAD~1")),ci_scope.Runs(True,False,False))
            finally:
                os.chdir(previous)

    def test_github_jobs_select_the_intended_partition_and_fail_closed(self):
        workflows = Path(__file__).resolve().parents[2] / ".github/workflows"
        selector = (workflows / "change-scope.yml").read_text()
        for field in ci_scope.FULL._fields:
            self.assertIn("value: " + "$" + "{{ jobs.scope.outputs." + field + " }}", selector)
            self.assertIn(field + ": " + "$" + "{{ steps.select.outputs." + field + " }}", selector)
        for suite,expected in (("quality", ["runtime"] + ["legacy"]*6),
                               ("next-runtime", ["legacy"]), ("control-plane", ["legacy"]*3),
                               ("cloud-native", ["native"]*2), ("cloud-execution", ["runtime"])):
            with self.subTest(workflow=suite):
                text = (workflows / (suite + ".yml")).read_text()
                self.assertIn("uses: ./.github/workflows/change-scope.yml", text)
                conditions = [line.strip() for line in text.splitlines() if "needs.select.outputs" in line]
                self.assertEqual(conditions, ["if: " + "$" + "{{ !cancelled() && (needs.select.result != 'success' || needs.select.outputs." + name + " != 'false') }}" for name in expected])
