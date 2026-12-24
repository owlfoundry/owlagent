#!/usr/bin/env python3
"""Check development versions or inject a release version into an ephemeral checkout."""

import argparse
from pathlib import Path
import re
import sys
import tomllib

ROOT = Path(__file__).resolve().parents[2]
DEV_VERSION = "0.0.0-dev"
PUBLISH_ORDER = (
    "owlagent-core",
    "owlagent-prices",
    "owlagent-model",
    "owlagent-storage",
    "owlagent-envd-client",
    "owlagent-harness",
    "owlagent-stream-protocol",
    "owlagent",
)
VERSION = re.compile(r"v((?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*)){2}(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?)")
DEPENDENCY_TABLES = ("dependencies", "dev-dependencies", "build-dependencies")


def release_version(tag: str) -> str:
    match = VERSION.fullmatch(tag)
    if not match:
        raise ValueError(f"expected a v-prefixed SemVer tag without build metadata, got {tag!r}")
    version = match[1]
    prerelease = version.partition("-")[2].split(".")
    if version == DEV_VERSION or any(part.isdigit() and len(part) > 1 and part.startswith("0") for part in prerelease):
        raise ValueError(f"invalid release version {version!r}")
    return version


def internal_dependencies(manifest):
    for scope in (manifest, *manifest.get("target", {}).values()):
        for table in DEPENDENCY_TABLES:
            for name, entry in scope.get(table, {}).items():
                dependency = entry if isinstance(entry, dict) else {}
                package = dependency.get("package", name)
                if package in PUBLISH_ORDER:
                    yield table, package, dependency


def verify_workspace(root: Path, workspace_text: str, version: str) -> None:
    workspace = tomllib.loads(workspace_text)["workspace"]
    if workspace["package"]["version"] != version:
        raise ValueError(f"workspace package version must be {version!r}")
    if sorted(workspace["members"]) != sorted(f"crates/{name}" for name in PUBLISH_ORDER):
        raise ValueError("workspace members do not match publish order")

    pins = workspace["dependencies"]
    for name in PUBLISH_ORDER[:-1]:
        pin = pins.get(name, {})
        if not isinstance(pin, dict) or pin.get("path") != f"crates/{name}" or pin.get("version") != f"={version}":
            raise ValueError(f"workspace dependency {name} needs its canonical path and exact version ={version}")

    for index, name in enumerate(PUBLISH_ORDER):
        path = root / "crates" / name / "Cargo.toml"
        manifest = tomllib.loads(path.read_text(encoding="utf-8"))
        package = manifest["package"]
        if package["name"] != name or package["version"] != {"workspace": True}:
            raise ValueError(f"{name} must retain its crate name and inherit the workspace version")
        for table, dependency, entry in internal_dependencies(manifest):
            # Cargo drops path-only dev dependencies when publishing the crate.
            if table == "dev-dependencies" and dependency == name and entry == {"path": ".", "features": ["testing"]}:
                continue
            if dependency not in PUBLISH_ORDER[:index]:
                raise ValueError(f"{name} must be published after its dependency {dependency}")
            if entry.get("workspace") is not True:
                raise ValueError(f"{name} must inherit the versioned {dependency} workspace dependency")


def check_dev(root: Path) -> None:
    verify_workspace(root, (root / "Cargo.toml").read_text(encoding="utf-8"), DEV_VERSION)


def prepare(root: Path, tag: str) -> str:
    version = release_version(tag)
    path = root / "Cargo.toml"
    original = path.read_text(encoding="utf-8")
    verify_workspace(root, original, DEV_VERSION)

    # Replace only the exact version declarations owned by the workspace.
    old = re.escape(DEV_VERSION)
    changed = re.sub(rf'(?m)^(\[workspace\.package\]\n(?:[^\[\n].*\n)*?version = "){old}("[ \t]*$)',
                     lambda match: f"{match[1]}{version}{match[2]}", original)
    for name in PUBLISH_ORDER[:-1]:
        pattern = rf'(?m)^({name} = \{{ path = "crates/{name}", version = "=){old}(" \}}[ \t]*$)'
        changed = re.sub(pattern, lambda match: f"{match[1]}{version}{match[2]}", changed)

    verify_workspace(root, changed, version)
    path.write_text(changed, encoding="utf-8")
    return version


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check-dev", action="store_true")
    mode.add_argument("--tag", help="Release tag, e.g. v0.1.0 or v0.1.0-rc.1")
    mode.add_argument("--publish-order", action="store_true")
    args = parser.parse_args()
    try:
        if args.tag:
            print(prepare(ROOT, args.tag))
        elif args.check_dev:
            check_dev(ROOT)
        else:
            print("\n".join(PUBLISH_ORDER))
    except (OSError, KeyError, TypeError, ValueError) as error:
        parser.exit(1, f"release preparation: {error}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
