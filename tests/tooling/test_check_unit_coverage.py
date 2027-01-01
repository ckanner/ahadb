"""Adversarial unit fixtures for the coverage gate, not database tests."""

import copy
from contextlib import redirect_stdout
import importlib.util
import io
import json
from pathlib import Path
import runpy
import sys
import tempfile
import unittest
from unittest.mock import patch


SCRIPT = Path(__file__).resolve().parents[2] / "scripts/check_unit_coverage.py"
SPEC = importlib.util.spec_from_file_location("check_unit_coverage", SCRIPT)
gate = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(gate)


class CoverageGateTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        # Match main() on systems where the temporary directory is a symlink.
        self.root = Path(self.directory.name).resolve()
        self.source = "crates/example/src/lib.rs"
        self.write(self.source, "pub fn answer() -> u8 { 42 }\n")
        self.write("crates/example/src/tests.rs", "// unit fixture\n")
        self.write("experiments/probe/probe.rs", "// research fixture\n")
        self.write("target/generated.rs", "// build output\n")
        self.policy = {
            "required_percent": 100,
            "test_tier": "unit",
            "rust_metrics": list(gate.METRICS),
            "rust_test_sources": ["crates/example/src/tests.rs"],
            "research_harness_roots": ["experiments/probe"],
        }
        self.file = {
            "filename": str(self.root / self.source),
            "summary": {metric: {"count": 2, "covered": 2} for metric in gate.METRICS},
        }
        self.report = {"type": "llvm.coverage.json.export", "data": [{"files": [self.file]}]}

    def write(self, path, text):
        destination = self.root / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(text)

    def inspect(self):
        return gate.inspect(self.report, self.policy, self.root)

    def test_exact_counters_pass_and_nonproduction_files_do_not_inflate_them(self):
        for filename in ["crates/example/src/tests.rs", "/outside/dependency.rs"]:
            self.report["data"][0]["files"].append({"filename": filename, "summary": {}})
        errors, rows = self.inspect()
        self.assertEqual(errors, [])
        self.assertEqual(len(rows), 1)
        self.assertIn("branches=2/2", rows[0])

    def test_relative_report_paths_are_resolved(self):
        self.file["filename"] = self.source
        self.assertEqual(self.inspect()[0], [])

    def test_policy_cannot_lower_threshold_change_tier_or_omit_metrics(self):
        for field, value in [("required_percent", 99), ("test_tier", "integration"), ("rust_metrics", ["lines"])]:
            with self.subTest(field=field):
                policy = copy.deepcopy(self.policy)
                policy[field] = value
                self.assertTrue(gate.inspect(self.report, policy, self.root)[0])

    def test_unknown_production_file_is_not_silently_excluded(self):
        self.write("bin/new.rs", "fn main() {}\n")
        self.write("crates/example/src/target/helper.rs", "pub fn f() {}\n")
        self.assertIn("production source missing", " ".join(self.inspect()[0]))
        self.assertIn("src/target/helper.rs", " ".join(self.inspect()[0]))

    def test_research_or_build_files_compiled_into_unit_target_are_rejected(self):
        for filename in ["experiments/probe/probe.rs", "target/generated.rs"]:
            with self.subTest(filename=filename):
                report = copy.deepcopy(self.report)
                report["data"][0]["files"].append({"filename": filename, "summary": {}})
                self.assertIn("compiled into unit target", " ".join(gate.inspect(report, self.policy, self.root)[0]))

    def test_stale_test_classification_fails(self):
        self.policy["rust_test_sources"].append("missing.rs")
        self.assertIn("stale test-source", " ".join(self.inspect()[0]))

    def test_no_production_sources_is_not_a_pass(self):
        (self.root / self.source).unlink()
        self.assertIn("zero denominator", " ".join(self.inspect()[0]))

    def test_source_cannot_turn_off_coverage(self):
        for annotation in ["#[coverage(off)]", "#[cfg(coverage)]", "#[cfg(not(coverage))]", "#[cfg(not(coverage_nightly))]", "#[cfg_attr(coverage,\n allow(dead_code))]"]:
            self.write(self.source, annotation + "\npub fn f() {}\n")
            self.assertIn("exclusion is forbidden", " ".join(self.inspect()[0]))

    def test_wrong_format_is_rejected(self):
        self.report["type"] = "invented"
        self.assertIn("expected LLVM", " ".join(self.inspect()[0]))

    def test_duplicate_files_cannot_hide_a_failed_counter(self):
        self.report["data"][0]["files"].append(copy.deepcopy(self.file))
        self.assertIn("duplicate production", " ".join(self.inspect()[0]))

    def test_missing_metric_is_rejected(self):
        del self.file["summary"]["branches"]
        self.assertIn("missing metric branches", " ".join(self.inspect()[0]))

    def test_noninteger_counters_are_rejected(self):
        for count, covered in [(2.0, 2), (2, "2"), (True, 1)]:
            self.file["summary"]["lines"] = {"count": count, "covered": covered}
            self.assertIn("non-integer lines", " ".join(self.inspect()[0]))

    def test_negative_or_impossible_counters_are_rejected(self):
        for count, covered in [(-1, 0), (2, -1), (2, 3)]:
            self.file["summary"]["functions"] = {"count": count, "covered": covered}
            self.assertIn("invalid functions", " ".join(self.inspect()[0]))

    def test_zero_executable_denominator_and_unmeasured_branches_fail(self):
        for metric in gate.METRICS:
            self.file["summary"][metric] = {"count": 0, "covered": 0}
        errors = " ".join(self.inspect()[0])
        for metric in gate.METRICS:
            self.assertIn(f"empty executable {metric} denominator: {self.source}", errors)
        self.assertIn("branch measurement is absent", errors)

    def test_zero_branch_denominator_cannot_be_hidden_by_a_measured_file(self):
        entrypoint = "crates/example/src/main.rs"
        self.write(entrypoint, "fn main() { example::answer(); }\n")
        thin_file = copy.deepcopy(self.file)
        thin_file["filename"] = str(self.root / entrypoint)
        thin_file["summary"]["branches"] = {"count": 0, "covered": 0}
        self.report["data"][0]["files"].append(thin_file)
        errors, rows = self.inspect()
        self.assertEqual(errors, [f"empty executable branches denominator: {entrypoint}"])
        self.assertEqual(len(rows), 2)
        self.assertIn("branches=2/2", rows[0])
        self.assertIn("branches=0/0", rows[1])

    def test_command_rejects_zero_branches_without_claiming_100_percent(self):
        self.file["summary"]["branches"] = {"count": 0, "covered": 0}
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(gate.main(self.save()), 1)
        self.assertIn(f"FAIL: empty executable branches denominator: {self.source}", output.getvalue())
        self.assertNotIn("PASS:", output.getvalue())

    def test_experiment_only_exempts_named_integration_test_directory(self):
        self.write("experiments/native/tests/cases.rs", "// integration fixture")
        self.policy["research_harness_roots"].append("experiments/native/tests")
        self.assertEqual(self.inspect()[0], [])
        self.write("experiments/native/src/lib.rs", "pub fn production() {}")
        self.assertIn("experiments/native/src/lib.rs", " ".join(self.inspect()[0]))
        self.policy["research_harness_roots"].append("experiments/native/src")
        self.assertIn("invalid research exclusion", " ".join(self.inspect()[0]))

    def test_near_100_is_not_rounded_to_a_pass(self):
        self.file["summary"]["lines"] = {"count": 1000000, "covered": 999999, "percent": 100.0}
        self.assertIn("999999/1000000", " ".join(self.inspect()[0]))

    def save(self):
        self.write("contracts/coverage-policy.json", json.dumps(self.policy))
        self.write("report.json", json.dumps(self.report))
        return [str(self.root / "report.json"), "--root", str(self.root)]

    def test_command_success_with_default_and_explicit_policy(self):
        args = self.save()
        for extra in [[], ["--policy", str(self.root / "contracts/coverage-policy.json")]]:
            with redirect_stdout(io.StringIO()) as output:
                self.assertEqual(gate.main(args + extra), 0)
            self.assertIn("PASS", output.getvalue())

    def test_command_rejects_uncovered_code(self):
        self.file["summary"]["regions"]["covered"] = 1
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(gate.main(self.save()), 1)
        self.assertIn("FAIL", output.getvalue())

    def test_command_handles_missing_or_malformed_input(self):
        args = self.save()
        for contents in ["not json", "{}", "[]", '{"data":null}']:
            self.write("report.json", contents)
            with redirect_stdout(io.StringIO()) as output:
                self.assertEqual(gate.main(args), 1)
            self.assertIn("Invalid coverage input", output.getvalue())
        (self.root / "report.json").unlink()
        with redirect_stdout(io.StringIO()):
            self.assertEqual(gate.main(args), 1)

    def test_cli_entry_uses_the_same_gate(self):
        with patch.object(sys, "argv", [str(SCRIPT)] + self.save()), redirect_stdout(io.StringIO()):
            with self.assertRaises(SystemExit) as result:
                runpy.run_path(str(SCRIPT), run_name="__main__")
        self.assertEqual(result.exception.code, 0)

    def cloud_fixture(self):
        self.cloud = self.root / "crates/cloud"
        self.cloud_policy = dict(self.policy, schema_version=1, research_harness_roots=[],
                                 rust_test_sources=["decision/src/tests.rs"])
        self.policy_file = self.cloud / "coverage-policy.json"
        self.test_file = self.cloud / "decision/src/tests.rs"
        self.cloud_lib = self.cloud / "decision/src/lib.rs"
        self.write(self.test_file, "#![cfg(test)]\n#[test] fn unit() {}\n")
        self.write(self.cloud_lib, "mod tests;\npub fn read(x: bool) -> bool { !x }\n")
        self.write(self.policy_file, json.dumps(self.cloud_policy))
        self.cloud_report = copy.deepcopy(self.report)
        self.cloud_file = self.cloud_report["data"][0]["files"][0]
        self.cloud_file["filename"] = str(self.cloud_lib)
        self.cloud_json = self.root / "cloud.json"
        self.write(self.cloud_json, json.dumps(self.cloud_report))

    def combined(self):
        return gate.inspect(self.report, self.policy, self.root, self.cloud_report)

    def test_joint_maps_and_standalone_cloud_have_distinct_scopes(self):
        self.cloud_fixture()
        self.cloud_report["data"][0]["files"].append({"filename": str(self.test_file)})
        errors, rows = self.combined()
        self.assertEqual(errors, [])
        self.assertEqual(len(rows), 2)
        self.assertIn("crates/cloud/decision/src/lib.rs", rows[0])
        self.assertIn(self.source, rows[1])
        for args, scope in [
            (self.save() + ["--cloud-report", str(self.cloud_json)], "repository"),
            ([str(self.cloud_json), "--root", str(self.cloud), "--policy", str(self.policy_file)],
             "cloud workspace"),
        ]:
            with redirect_stdout(io.StringIO()) as output:
                self.assertEqual(gate.main(args), 0)
            self.assertIn(f"in the {scope}", output.getvalue())

    def test_joint_gate_requires_one_map_per_workspace(self):
        self.assertIn("unexpected --cloud-report", " ".join(
            gate.inspect(self.report, self.policy, self.root, self.report)[0]))
        self.cloud_fixture()
        self.assertIn("--cloud-report is required", " ".join(self.inspect()[0]))
        self.assertIn("wrong workspace", " ".join(
            gate.inspect(self.report, self.policy, self.root, self.report)[0]))
        self.cloud_report["data"].clear()
        self.assertIn("production source missing", " ".join(self.combined()[0]))
        self.cloud_lib.unlink()
        self.assertIn("zero denominator", " ".join(self.combined()[0]))

    def test_wrong_workspace_rejected_even_with_a_complete_correct_map(self):
        self.cloud_fixture()
        for report, other in [
            (self.report, self.cloud_lib), (self.report, self.test_file),
            (self.cloud_report, self.root / self.source),
        ]:
            with self.subTest(filename=other):
                report["data"].append({"files": [{"filename": str(other)}]})
                self.assertIn("wrong workspace", " ".join(self.combined()[0]))
                if report is self.cloud_report:
                    errors, _ = gate.inspect(report, self.cloud_policy, self.cloud)
                    self.assertIn("wrong workspace", " ".join(errors))
                report["data"].pop()

    def test_relative_paths_duplicate_aliases_and_unknown_files_fail(self):
        self.cloud_fixture()
        for file in [self.file, self.cloud_file]:
            original = file["filename"]
            file["filename"] = str(Path(original).relative_to(self.root))
            self.assertIn("absolute report path required", " ".join(self.combined()[0]))
            file["filename"] = original
        duplicate = dict(self.cloud_file, filename=str(self.cloud_lib.parent / "../src/lib.rs"))
        self.cloud_report["data"].append({"files": [duplicate]})
        self.assertIn("duplicate production", " ".join(self.combined()[0]))
        self.cloud_report["data"].pop()
        self.write(self.cloud / "decision/src/target/unlisted.rs", "// new module")
        self.assertIn("target/unlisted.rs", " ".join(self.combined()[0]))
        self.write(self.cloud / "target/nested.rs", "// outside the repository build directory")
        errors, _ = gate.inspect(self.cloud_report, self.cloud_policy, self.cloud)
        self.assertIn("target/nested.rs", " ".join(errors))

    def test_joint_gate_never_sums_or_borrows_counters(self):
        self.cloud_fixture()
        for metric in gate.METRICS:
            for invalid, reason in [
                ({"count": 0, "covered": 0}, f"empty executable {metric} denominator"),
                ({"count": 2, "covered": 1}, f"uncovered {metric}"),
                (None, f"missing metric {metric}"),
            ]:
                with self.subTest(metric=metric, invalid=invalid):
                    self.cloud_file["summary"][metric] = invalid
                    self.assertIn(f"{reason}: crates/cloud", " ".join(self.combined()[0]))
            self.cloud_file["summary"][metric] = {"count": 2, "covered": 2}

    def test_root_cannot_reclassify_or_hide_production(self):
        self.cloud_fixture()
        for key, value in [
            ("rust_test_sources", ["crates/cloud/decision/src/tests.rs"]),
            ("rust_test_sources", [self.source]),
            ("rust_test_sources", ["crates/example/src/tests.rs"] * 2),
            ("rust_test_sources", ["crates/example/../example/src/tests.rs"]),
            ("rust_test_sources", [str(self.root / "crates/example/src/tests.rs")]),
            ("rust_test_sources", ["./crates/example/src/tests.rs"]),
            ("research_harness_roots", ["crates"]),
            ("research_harness_roots", ["experiments/../crates/cloud"]),
        ]:
            with self.subTest(key=key, value=value):
                policy = dict(self.policy, **{key: value})
                self.assertTrue(gate.inspect(self.report, policy, self.root, self.cloud_report)[0])

    def test_cloud_policy_has_no_research_or_production_escape(self):
        self.cloud_fixture()
        for key, value in [
            ("schema_version", True), ("schema_version", 2),
            ("test_tier", "integration"), ("required_percent", 100.0),
            ("rust_metrics", list(gate.METRICS)[:-1]),
            ("rust_test_sources", ["decision/src/lib.rs"]),
            ("rust_test_sources", ["../example/src/tests.rs"]),
            ("rust_test_sources", ["decision/src/tests.rs", "decision/src/tests.rs"]),
            ("research_harness_roots", ["experiments/probe"]),
            ("exclude", ["decision/src/lib.rs"]),
        ]:
            with self.subTest(key=key, value=value):
                self.write(self.policy_file, json.dumps(dict(self.cloud_policy, **{key: value})))
                self.assertTrue(self.combined()[0])
        self.write(self.policy_file, json.dumps(self.cloud_policy))
        self.write(self.test_file, "pub fn production() {}\n")
        self.assertIn("test-only tests.rs", " ".join(self.combined()[0]))

    def test_cloud_policy_must_be_local_and_present(self):
        self.cloud_fixture()
        other = self.root / "copy.json"
        self.policy_file.rename(other)
        args = self.save() + ["--cloud-report", str(self.cloud_json)]
        with redirect_stdout(io.StringIO()):
            self.assertEqual(gate.main(args), 1)
            self.assertEqual(gate.main([str(self.cloud_json), "--root", str(self.cloud),
                                        "--policy", str(other)]), 1)
            self.policy_file.symlink_to(other)
            self.assertEqual(gate.main(args), 1)

    def test_json_duplicate_keys_and_malformed_path_lists_are_rejected(self):
        args = self.save()
        for value in [
            '{"covered":0, "covered":1}', json.dumps(dict(self.policy, rust_test_sources={})),
            json.dumps(dict(self.policy, research_harness_roots="crates")),
        ]:
            self.write("contracts/coverage-policy.json", value)
            with redirect_stdout(io.StringIO()) as output:
                self.assertEqual(gate.main(args), 1)
            self.assertIn("Invalid coverage input", output.getvalue())

    def test_unreadable_tree_and_linked_sources_fail_closed(self):
        self.cloud_fixture()
        (self.cloud / "hidden").symlink_to(self.root / "crates/example", target_is_directory=True)
        (self.cloud / "other.rs").symlink_to(self.cloud_lib)
        self.assertEqual(sum("symlink" in error for error in self.combined()[0]), 2)
        with patch.object(gate.os, "scandir", side_effect=PermissionError("unreadable")):
            with self.assertRaisesRegex(PermissionError, "unreadable"):
                self.combined()


if __name__ == "__main__":
    unittest.main()
