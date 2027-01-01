#!/usr/bin/env python3
"""Fail closed on missing source files, missing counters, or uncovered code.

This checks one unit-only LLVM export per workspace. The fixed CI commands
own collection and cleanup. Report contents alone cannot prove provenance.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import sys


ROOT = Path(__file__).resolve().parents[1]
METRICS = ("lines", "functions", "regions", "branches")
IGNORED_ROOTS = {".git", "target", "node_modules", ".venv", "__pycache__"}
CLOUD = Path("crates/cloud")
CLOUD_POLICY = "coverage-policy.json"
CLOUD_FIELDS = {
    "schema_version", "required_percent", "test_tier", "rust_metrics",
    "rust_test_sources", "research_harness_roots",
}


def read_json(path: Path) -> dict:
    """Reject duplicate keys before a second value can mask a failed counter."""
    def unique(pairs):
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError(f"duplicate JSON field in {path}")
        return result

    return json.loads(path.read_text(), object_pairs_hook=unique)


def policy_paths(
    policy: dict, base: Path, cloud: bool, errors: list[str]
) -> tuple[set[Path], set[Path]]:
    """Keep test classifications workspace-local and research outside crates."""
    if (type(policy.get("required_percent")) is not int
            or policy["required_percent"] != 100 or policy.get("test_tier") != "unit"):
        errors.append("policy must require 100% from unit tests")
    if policy.get("rust_metrics") != list(METRICS):
        errors.append("all Rust metrics must be measured")
    tests = policy["rust_test_sources"]
    research = policy["research_harness_roots"]
    if not isinstance(tests, list) or not isinstance(research, list):
        raise ValueError("coverage path lists required")
    if cloud:
        if (set(policy) != CLOUD_FIELDS or type(policy["schema_version"]) is not int
                or policy["schema_version"] != 1 or research):
            errors.append("cloud policy must be schema 1 without research exclusions")
    if len(set(tests)) != len(tests):
        errors.append("duplicate test-source classification")
    for directory in research:
        if not re.fullmatch(r"experiments/[A-Za-z0-9_-]+(?:/tests)?", directory):
            errors.append(f"invalid research exclusion: {directory}")
    for test in tests:
        path = base / test
        if (not path.is_relative_to(base) or path.relative_to(base).as_posix() != test
                or ".." in path.parts or path.resolve() != path or not path.is_file()):
            errors.append(f"stale test-source classification or noncanonical path: {test}")
        elif cloud:
            if (not re.fullmatch(r"[A-Za-z0-9_-]+/src/tests\.rs", test)
                    or not path.read_text().startswith("#![cfg(test)]\n")):
                errors.append(f"cloud tests require a test-only tests.rs module: {test}")
        elif path.is_relative_to(base / CLOUD) or not re.fullmatch(
            r"(?:crates/.+/src/(?:.+/)?(?:\w+_tests|tests|tests/\w+)|tests/tooling/fixtures/\w+)\.rs", test
        ):
            errors.append(f"invalid root test-source classification: {test}")
    return {base / test for test in tests}, {base / path for path in research}


def walk_error(error: OSError) -> None:
    raise error


def production_sources(
    root: Path, repo: Path, tests: set[Path], research: set[Path], errors: list[str]
) -> set[Path]:
    """Walk the entire tree once. Only repository-level build roots are ignored."""
    sources = set()
    for directory, children, filenames in os.walk(root, onerror=walk_error):
        parent = Path(directory)
        if parent == repo:
            children[:] = [child for child in children if child not in IGNORED_ROOTS]
        for child in children:
            if (parent / child).is_symlink():
                errors.append(f"symlink in source tree: {parent / child}")
        for filename in filenames:
            path = parent / filename
            if not filename.endswith(".rs"):
                continue
            if path.is_symlink() or not path.is_file():
                errors.append(f"symlink or non-regular Rust source: {path}")
                continue
            if path in tests or research.intersection(path.parents):
                continue
            sources.add(path)
            if re.search(
                r"coverage\s*\(\s*off\s*\)|\b(?:cfg|cfg_attr)\s*\([^]]*\bcoverage(?:_nightly)?\b",
                path.read_text(),
            ):
                errors.append(f"source coverage exclusion is forbidden: {path.relative_to(root)}")
    return sources


def inspect(
    report: dict, policy: dict, root: Path, cloud_report: dict | None = None
) -> tuple[list[str], list[str]]:
    """Bind counters to their owner by absolute path before checking per-file totals."""
    errors: list[str] = []
    root = root.resolve()
    standalone = root.parts[-2:] == CLOUD.parts
    repo = root.parents[1] if standalone else root
    cloud = repo / CLOUD
    combined = not standalone and cloud.exists()
    tests, research = policy_paths(policy, root, standalone, errors)
    reports = [(standalone, report)]
    if combined:
        local = cloud / CLOUD_POLICY
        if local.resolve() != local:
            raise ValueError("cloud policy must be local")
        cloud_tests, _ = policy_paths(read_json(local), cloud, True, errors)
        tests.update(cloud_tests)
        if cloud_report is None:
            errors.append("a separate --cloud-report is required")
        else:
            reports.append((True, cloud_report))
    elif cloud_report is not None:
        errors.append("unexpected --cloud-report without two workspaces")

    production = production_sources(root, repo, tests, research, errors)
    sources = {path.relative_to(root).as_posix() for path in production}
    summaries: dict[str, dict] = {}
    seen = set()
    for is_cloud, export in reports:
        if not any(path.is_relative_to(cloud) == is_cloud for path in production):
            errors.append("no production Rust source files in workspace; zero denominator is not 100%")
        if export.get("type") != "llvm.coverage.json.export":
            errors.append("expected LLVM coverage JSON export")
        for data in export["data"]:
            for file in data["files"]:
                path = Path(file["filename"])
                if not path.is_absolute():
                    if combined or standalone:
                        errors.append(f"absolute report path required: {path}")
                        continue
                    path = root / path
                path = path.resolve()
                if not path.is_relative_to(repo):
                    continue
                if path.is_relative_to(cloud) != is_cloud:
                    errors.append(f"wrong workspace report: {path.relative_to(repo)}")
                    continue
                name = path.relative_to(root).as_posix()
                if path in seen:
                    errors.append(f"duplicate production or test file in report: {name}")
                seen.add(path)
                if path in production:
                    summaries[name] = file["summary"]
                elif path not in tests:
                    errors.append(f"unclassified or research source compiled into unit target: {name}")

    rows = check_counters(sources, summaries, errors)
    return errors, rows


def check_counters(sources: set[str], summaries: dict[str, dict], errors: list[str]) -> list[str]:
    """Require exact positive denominators in every production file without rounding."""
    rows = []
    total_branches = 0
    for name in sorted(sources):
        if name not in summaries:
            errors.append(f"production source missing from coverage map: {name}")
            continue
        counters = []
        for metric in METRICS:
            counter = summaries[name].get(metric)
            if not isinstance(counter, dict):
                errors.append(f"missing metric {metric}: {name}")
                continue
            count, covered = counter.get("count"), counter.get("covered")
            if type(count) is not int or type(covered) is not int:
                errors.append(f"non-integer {metric} counters: {name}")
                continue
            if count < 0 or covered < 0 or covered > count:
                errors.append(f"invalid {metric} counters: {name}")
                continue
            if metric == "branches":
                total_branches += count
            if count == 0:
                errors.append(f"empty executable {metric} denominator: {name}")
            if covered != count:
                errors.append(f"uncovered {metric}: {name}: {covered}/{count}")
            counters.append(f"{metric}={covered}/{count}")
        rows.append(f"{name}: " + ", ".join(counters))
    if total_branches == 0:
        errors.append("branch measurement is absent; do not label 0/0 as 100%")
    return rows


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("--cloud-report", type=Path)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--policy", type=Path)
    args = parser.parse_args(argv)
    root = args.root.resolve()
    policy_path = args.policy or root / "contracts/coverage-policy.json"
    try:
        if root.parts[-2:] == CLOUD.parts and policy_path.resolve() != root / CLOUD_POLICY:
            raise ValueError("cloud policy must be local")
        cloud_report = read_json(args.cloud_report) if args.cloud_report else None
        errors, rows = inspect(read_json(args.report), read_json(policy_path), root, cloud_report)
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
        print(f"Invalid coverage input: {error}")
        return 1
    for row in rows:
        print(row)
    if errors:
        for error in errors:
            print(f"FAIL: {error}")
        return 1
    scope = "cloud workspace" if root.parts[-2:] == CLOUD.parts else "repository"
    print(f"PASS: every production Rust source in the {scope} is present; unit counters are 100%.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
