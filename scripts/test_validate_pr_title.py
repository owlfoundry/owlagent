#!/usr/bin/env python3
"""Exercise the PR title command used by GitHub Actions."""

from pathlib import Path
import subprocess
import sys

SCRIPT = Path(__file__).with_name("validate-pr-title.py")


def validate(title: str):
    return subprocess.run([sys.executable, SCRIPT, "--", title], capture_output=True, text=True)


def test_accepts_supported_scopes_and_breaking_changes():
    for scope in "core model storage envd harness stream facade spec docs repo all".split():
        assert validate(f"feat({scope}): expose typed boundaries").returncode == 0
    assert validate("fix(harness+stream)!: preserve accepted input").returncode == 0


def test_rejects_invalid_title_shapes_and_scopes():
    for title in (
        "fix: define scope", "fix(core+core): define scope", "fix(all+core): define scope",
        "fix(server): define scope", "new(core): define scope", "docs(spec): Capitalized",
        "test(model): trailing period.", "fix(core):  extra space", "fix(core):\ttab",
        "fix(core): embedded\nnewline", " fix(core): leading space", "fix(core): trailing space ",
    ):
        result = validate(title)
        assert result.returncode == 1, title
        assert "invalid pull request title" in result.stderr, title


if __name__ == "__main__":
    test_accepts_supported_scopes_and_breaking_changes()
    test_rejects_invalid_title_shapes_and_scopes()
    print("PR title tests passed")
