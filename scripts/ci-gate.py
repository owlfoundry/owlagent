#!/usr/bin/env python3
"""Select CI checks from changed paths and verify required job results."""

import fnmatch
import json
import os
import subprocess
import sys

WORKSPACE_INPUTS = ("Cargo.*", "rust-toolchain.toml", ".cargo/*", "Makefile", ".github/workflows/rust.yml")
NATIVE_PR_INPUTS = (
    *WORKSPACE_INPUTS,
    "crates/owlagent-envd-client/*", "crates/owlagent-storage/*",
    "crates/owlagent-harness/src/env*", "crates/owlagent-harness/src/browser*",
    "crates/owlagent-harness/src/mcp*", "crates/owlagent-harness/src/subagents/acp/*",
    "crates/owlagent-harness/src/rpc_stdio.rs",
)
PACKAGE_INPUTS = (
    *WORKSPACE_INPUTS, "crates/*", "LICENSE", ".gitignore", ".gitattributes", "scripts/release/*",
    ".github/workflows/release.yml",
)
RUST_INPUTS = (*PACKAGE_INPUTS, "rustfmt.toml", "clippy.toml", "deny.toml")
APP_INPUTS = ("app/*", "crates/*", "Cargo.*", ".cargo/*", "rust-toolchain.toml", "rustfmt.toml", "clippy.toml",
              "Makefile", ".github/workflows/app.yml")
DOCS_INPUTS = ("docs/*", ".github/workflows/docs*.yml")
DISPATCH_INPUTS = {".github/workflows/ci.yml", "scripts/ci-gate.py"}


def select_checks(paths, event, *, run_all=False):
    full = run_all or event in {"schedule", "workflow_dispatch"} or not paths.isdisjoint(DISPATCH_INPUTS)

    def matches(patterns):
        return any(fnmatch.fnmatchcase(path, pattern) for path in paths for pattern in patterns)

    rust = full or matches(RUST_INPUTS)
    return {
        "rust": rust,
        "app_rust": full or matches(APP_INPUTS),
        "docs": full or matches(DOCS_INPUTS),
        "package": full or matches(PACKAGE_INPUTS),
        "native_platforms": full or (rust if event == "push" else matches(NATIVE_PR_INPUTS)),
    }


def resolve_base(event, event_base):
    if event in {"schedule", "workflow_dispatch"} or not event_base or set(event_base) == {"0"}:
        return None
    result = subprocess.run(
        ["git", "rev-parse", "--verify", "--end-of-options", f"{event_base}^{{commit}}"],
        capture_output=True, text=True, check=False,
    )
    if result.returncode:
        # A force-push could leave the previous commit unavailable. Check more, not less.
        return None
    return result.stdout.strip()


def changed_paths(base):
    # GitHub checks out the synthetic merge commit for pull_request. The base SHA
    # is its base parent; this diff measures the actual tested tree.
    output = subprocess.check_output(["git", "diff", "--name-only", "--no-renames", "-z", base, "HEAD", "--"])
    return {os.fsdecode(path) for path in output.split(b"\0") if path}


def flag(outputs, name):
    value = outputs.get(name)
    if value not in ("true", "false"):
        raise ValueError(f"{name}: expected 'true' or 'false', got {value!r}")
    return value == "true"


def verify_results(needs, required):
    failed = False
    for job, should_run in required.items():
        result = needs.get(job, {}).get("result")
        expected = "success" if should_run else "skipped"
        print(f"{job}: {result} (expected {expected})")
        failed |= result != expected
    if unexpected := needs.keys() - required.keys():
        print(f"unexpected jobs: {', '.join(sorted(unexpected))}")
        failed = True
    return int(failed)


def verify_checks(needs):
    outputs = needs.get("changes", {}).get("outputs", {})
    rust, package, native = (flag(outputs, name) for name in ("rust", "package", "native_platforms"))
    if not rust and (package or native):
        raise ValueError("package and native_platforms require the Rust workflow")
    return verify_results(needs, {
        "changes": True, "hygiene": True, "workflows": True, "rust": rust, "docs": flag(outputs, "docs"),
        "app": flag(outputs, "app_rust"),
    })


def verify_rust(needs, options):
    return verify_results(needs, {
        "linux": True,
        "native": flag(options, "NATIVE_PLATFORMS"),
        "deny": True,
        "package": flag(options, "RUN_PACKAGE"),
    })


def main():
    match sys.argv[1:]:
        case ["paths", event, base]:
            base = resolve_base(event, base)
            paths = changed_paths(base) if base is not None else set()
            for key, enabled in select_checks(paths, event, run_all=base is None).items():
                print(f"{key}={str(enabled).lower()}")
            return 0
        case ["verify"]:
            return verify_checks(json.loads(os.environ["CI_NEEDS"]))
        case ["verify-rust"]:
            return verify_rust(json.loads(os.environ["CI_NEEDS"]), os.environ)
        case _:
            sys.exit("usage: ci-gate.py paths EVENT BASE | verify | verify-rust")


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, subprocess.CalledProcessError) as error:
        sys.exit(f"CI Gate: {error}")
