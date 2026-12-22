#!/usr/bin/env python3
"""Test routing and result propagation independently of workflow YAML."""

from pathlib import Path
import importlib.util
import json
import os
import subprocess
import sys

SCRIPT = Path(__file__).with_name("ci-gate.py")
SPEC = importlib.util.spec_from_file_location("ci_gate", SCRIPT)
GATE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(GATE)


def test_dispatches_expensive_checks_only_for_relevant_inputs():
    assert not any(GATE.select_checks({"spec/README.md"}, "pull_request").values())
    assert not any(GATE.select_checks({".github/FUNDING.yml"}, "push").values())
    assert GATE.select_checks({"deny.toml"}, "push") == {
        "rust": True, "docs": False, "package": False, "native_platforms": False,
    }
    assert GATE.select_checks({"LICENSE"}, "pull_request") == {
        "rust": True, "docs": False, "package": True, "native_platforms": False,
    }
    assert GATE.select_checks({"crates/owlagent-core/src/lib.rs"}, "pull_request") == {
        "rust": True, "docs": False, "package": True, "native_platforms": True,
    }
    for path in ("docs/zh/guide/architecture.md", ".github/workflows/docs-preview-cleanup.yml"):
        assert GATE.select_checks({path}, "push") == {
            "rust": False, "docs": True, "package": False, "native_platforms": False,
        }
    assert all(GATE.select_checks({"scripts/ci-gate.py"}, "push").values())
    for event in ("schedule", "workflow_dispatch"):
        assert all(GATE.select_checks(set(), event).values())


def test_first_push_runs_full_checks():
    result = subprocess.run(
        [sys.executable, SCRIPT, "paths", "push", "0" * 40], capture_output=True, text=True, check=True,
    )
    assert set(result.stdout.splitlines()) == {"rust=true", "docs=true", "package=true", "native_platforms=true"}


def run_gate(mode, needs, **options):
    return subprocess.run(
        [sys.executable, SCRIPT, mode], capture_output=True, text=True,
        env={**os.environ, "CI_NEEDS": json.dumps(needs), **options},
    )


def test_outer_gate_catches_inconsistent_dispatch_and_failed_checks():
    jobs = {name: {"result": "success"} for name in ("changes", "hygiene", "workflows")}
    jobs["changes"]["outputs"] = {"rust": "false", "docs": "false", "package": "false", "native_platforms": "false"}
    jobs["rust"] = {"result": "skipped"}
    jobs["docs"] = {"result": "skipped"}
    assert run_gate("verify", jobs).returncode == 0
    jobs["hygiene"]["result"] = "cancelled"
    assert run_gate("verify", jobs).returncode == 1
    jobs["changes"]["outputs"]["package"] = "true"
    assert "require the Rust workflow" in run_gate("verify", jobs).stderr


def test_outer_gate_requires_selected_docs_and_expected_skip():
    jobs = {name: {"result": "success"} for name in ("changes", "hygiene", "workflows", "docs")}
    jobs["changes"]["outputs"] = {"rust": "false", "docs": "true", "package": "false", "native_platforms": "false"}
    jobs["rust"] = {"result": "skipped"}
    assert run_gate("verify", jobs).returncode == 0
    for outcome in ("skipped", "failure", "cancelled"):
        jobs["docs"]["result"] = outcome
        assert run_gate("verify", jobs).returncode == 1
    del jobs["docs"]
    assert run_gate("verify", jobs).returncode == 1


def test_rust_gate_requires_every_selected_job_and_accepts_expected_skips():
    jobs = {name: {"result": "success"} for name in ("checks", "test", "deny", "native")}
    jobs["package"] = {"result": "skipped"}
    options = {"NATIVE_PLATFORMS": "true", "RUN_PACKAGE": "false"}
    assert run_gate("verify-rust", jobs, **options).returncode == 0
    jobs["native"]["result"] = "skipped"
    assert run_gate("verify-rust", jobs, **options).returncode == 1
    del jobs["test"]
    result = run_gate("verify-rust", jobs, **options)
    assert result.returncode == 1 and "test: None" in result.stdout
    assert run_gate("verify-rust", jobs, **{**options, "RUN_PACKAGE": ""}).returncode == 1


if __name__ == "__main__":
    test_dispatches_expensive_checks_only_for_relevant_inputs()
    test_first_push_runs_full_checks()
    test_outer_gate_catches_inconsistent_dispatch_and_failed_checks()
    test_outer_gate_requires_selected_docs_and_expected_skip()
    test_rust_gate_requires_every_selected_job_and_accepts_expected_skips()
    print("CI gate tests passed")
