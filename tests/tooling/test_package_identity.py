"""Public package boundaries, independent of the v1 storage/wire identifiers."""
from __future__ import annotations

import json
from pathlib import Path
import tomllib
import unittest


ROOT = Path(__file__).resolve().parents[2]


def manifest(path: Path) -> dict:
    return tomllib.loads(path.read_text(encoding="utf-8"))


class PackageIdentityTests(unittest.TestCase):
    def test_workspace_and_standalone_consumers_agree_with_lockfiles(self):
        workspace = manifest(ROOT / "Cargo.toml")["workspace"]
        members = {ROOT / name for name in workspace["members"]}
        self.assertEqual(members, {ROOT / "crates" / ("ahadb-" + name) for name in (
            "sql", "object", "object-store", "object-sqlite", "service"
        )})
        cloud_root = ROOT / "crates/cloud"
        cloud_workspace = manifest(cloud_root / "Cargo.toml")["workspace"]
        cloud_members = {cloud_root / name for name in cloud_workspace["members"]}
        self.assertEqual(cloud_members, {p.parent for p in cloud_root.glob("*/Cargo.toml")})
        self.assertIn(cloud_root / "decision", cloud_members)
        standalone = {path.parent for path in (ROOT / "experiments").glob("*/Cargo.lock")}
        self.assertTrue(standalone)
        for directory in sorted(members | standalone | cloud_members):
            with self.subTest(directory=directory.name):
                crate = manifest(directory / "Cargo.toml")
                package = crate["package"]["name"]
                self.assertTrue(package.startswith("ahadb-"))
                if directory in members:
                    self.assertEqual(package, directory.name)
                if directory in cloud_members:
                    self.assertEqual(package, "ahadb-" + directory.name)
                lock_root = ROOT if directory in members else cloud_root if directory in cloud_members else directory
                lock = lock_root / "Cargo.lock"
                local = {p["name"] for p in manifest(lock)["package"] if "source" not in p}
                self.assertIn(package, local)
                self.assertFalse(any(p.startswith("scap-") for p in local))
                # A test-only Cargo consumer can legitimately omit [dependencies].
                for section in ("dependencies", "dev-dependencies", "build-dependencies"):
                    for name, spec in crate.get(section, {}).items():
                        if isinstance(spec, dict) and "path" in spec:
                            target = (directory / spec["path"]).resolve()
                            if directory in members:
                                self.assertIn(target, members, "object code cannot depend on a cloud-only source")
                            elif directory in cloud_members:
                                self.assertIn(target, cloud_members, "shared inputs require full evidence")
                            else:
                                self.assertIn(target, members | cloud_members)
                            package = spec.get("package", name)
                            self.assertEqual(package, manifest(target / "Cargo.toml")["package"]["name"])
                            self.assertIn(package, local)

    def test_service_and_node_entry_points(self):
        service = ROOT / "crates/ahadb-service"
        targets = manifest(service / "Cargo.toml")["bin"]
        self.assertIn({"name": "ahadb-server", "path": "src/main.rs"}, targets)
        self.assertTrue((service / "src/main.rs").is_file())
        for sdk in ("node", "node-codec"):
            directory = ROOT / "sdk" / sdk
            data = json.loads((directory / "package.json").read_text(encoding="utf-8"))
            self.assertEqual(data["name"], "@ahadb/" + sdk)
            self.assertTrue(data["private"])
            if sdk == "node":
                self.assertTrue((directory / data["bin"]["ahadb-owner-controller"]).is_file())
                for filename in data["exports"]["."].values():
                    self.assertTrue((directory / filename).is_file())
            else:
                self.assertTrue((directory / data["exports"]).is_file())

    def test_import_record_preserves_each_pull_request_identity(self):
        record = json.loads((ROOT / "docs/upstream/scap.json").read_text(encoding="utf-8"))
        prs = record["pull_requests"]
        self.assertEqual([p["number"] for p in prs], list(range(1, 79)))
        self.assertEqual(record["named_heads"]["main"], record["main"])
        self.assertEqual(sum(p["merged"] for p in prs), 45)
        self.assertEqual(sum(p["state"] == "open" and p["draft"] for p in prs), 6)
        for p in prs:
            self.assertEqual(p["url"], f"{record['repository']}/pull/{p['number']}")
            for key in ("base_sha", "head_sha"):
                self.assertRegex(p[key], r"^[0-9a-f]{40}$")
            self.assertEqual(p["merged"], p["merge_commit_sha"] is not None)
