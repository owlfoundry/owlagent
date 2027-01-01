#!/usr/bin/env python3
"""Inject the application tag into the nested manifest in a release checkout."""

import argparse
from pathlib import Path
import re
import tomllib

from check_migrations import check_migrations

APP = Path(__file__).resolve().parents[1]
DEV = "0.0.0-dev"
TAG = re.compile(r"app-v((?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*)){2}(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?)")


def release_version(tag: str) -> str:
    match = TAG.fullmatch(tag)
    if not match or match[1] == DEV or any(
        item.isdigit() and len(item) > 1 and item.startswith("0")
        for item in match[1].partition("-")[2].split(".")
    ):
        raise ValueError("expected an app-v prefixed SemVer release tag")
    if any(int(part) >= 2**64 for part in match[1].partition("-")[0].split(".")):
        raise ValueError("release version exceeds the updater's SemVer component range")
    return match[1]


def prepare(app: Path, tag: str | None) -> str:
    manifest = app / "Cargo.toml"
    source = manifest.read_text(encoding="utf-8")
    if tomllib.loads(source)["workspace"]["package"]["version"] != DEV:
        raise ValueError(f"expected {DEV} workspace package version")
    check_migrations(app, require_locked=tag is not None)
    if tag is None:
        return DEV
    version = release_version(tag)
    updated = source.replace(f'version = "{DEV}"', f'version = "{version}"', 1)
    if tomllib.loads(updated)["workspace"]["package"]["version"] != version:
        raise ValueError("unexpected workspace package version declaration")
    manifest.write_text(updated, encoding="utf-8")
    return version


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--tag")
    mode.add_argument("--check-dev", action="store_true")
    mode.add_argument("--version-of", metavar="TAG", help="Validate a tag without editing files")
    args = parser.parse_args()
    try:
        print(release_version(args.version_of) if args.version_of is not None else prepare(APP, args.tag))
    except (ValueError, KeyError, OSError) as error:
        parser.error(str(error))
