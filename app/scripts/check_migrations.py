#!/usr/bin/env python3
"""Validate the application migration order and locked SHA-256 prefix."""

import argparse
from collections.abc import Iterable
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess

APP = Path(__file__).resolve().parents[1]
MIGRATIONS = Path("crates/owlagent-server/migrations")
BASELINE = "baseline-manifest.json"
FILENAME = re.compile(r"([0-9]{14})_[a-z][a-z0-9]*(?:_[a-z0-9]+)*\.sql")


def migration_versions(names: Iterable[str]) -> dict[str, int]:
    versions = {}
    previous = 0
    for name in sorted(names):
        if name == BASELINE:
            continue
        match = FILENAME.fullmatch(name)
        if not match:
            raise ValueError(f"{name}: expected YYYYMMDDHHMMSS_<snake_case>.sql")
        stamp = match[1]
        try:
            datetime(int(stamp[:4]), *(int(stamp[i:i + 2]) for i in range(4, 14, 2)), tzinfo=timezone.utc)
        except ValueError as error:
            raise ValueError(f"{name}: invalid UTC timestamp") from error
        version = int(stamp)
        if version <= previous:
            raise ValueError(f"{name}: duplicate migration timestamp")
        versions[name] = version
        previous = version
    return versions


def baseline_hashes(raw: bytes) -> dict[str, str]:
    hashes = json.loads(raw)
    if not isinstance(hashes, dict) or any(
        not FILENAME.fullmatch(name) or not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value)
        for name, value in hashes.items()
    ):
        raise ValueError(f"{BASELINE}: expected migration names and lowercase SHA-256 digests")
    return hashes


def verify_prefix(current: dict[str, str], locked: dict[str, str]) -> None:
    if sorted(current)[:len(locked)] != sorted(locked):
        raise ValueError("migrations must append to the existing ordered prefix")
    for name, digest in locked.items():
        if current[name] != digest:
            raise ValueError(f"{name}: migration checksum changed")


def base_migrations(app: Path, ref: str) -> tuple[dict[str, str], dict[str, str]]:
    def git(*args: str) -> bytes:
        return subprocess.check_output(["git", *args], cwd=app, stderr=subprocess.PIPE)

    try:
        tree = git("rev-parse", "--verify", "--end-of-options", f"{ref}^{{tree}}").decode().strip()
        prefix = git("rev-parse", "--show-prefix").decode().strip() + MIGRATIONS.as_posix()
        directory = f"{tree}:{prefix}"
        names = git("ls-tree", "--full-tree", "-z", "--name-only", directory).decode().split("\0")[:-1]
        # The pre-baseline tree has no timestamped migrations or manifest.
        if names == ["0001_initial.sql"]:
            return {}, {}
        locked = baseline_hashes(git("show", f"{directory}/{BASELINE}"))
        files = {name: sha256(git("show", f"{directory}/{name}")).hexdigest() for name in migration_versions(names)}
        verify_prefix(files, locked)
        return files, locked
    except subprocess.CalledProcessError as error:
        raise ValueError(f"cannot read application migrations at {ref!r}") from error


def check_migrations(app: Path, base_ref: str | None = None, *, require_locked: bool = False) -> int:
    directory = app / MIGRATIONS
    entries = list(directory.iterdir())
    for entry in entries:
        if entry.is_symlink() or not entry.is_file():
            raise ValueError(f"{entry.name}: expected a regular migration file")
    names = migration_versions(entry.name for entry in entries)
    if not names:
        raise ValueError("missing application migration baseline")
    current = {name: sha256((directory / name).read_bytes()).hexdigest() for name in names}
    locked = baseline_hashes((directory / BASELINE).read_bytes())
    verify_prefix(current, locked)
    if require_locked and locked != current:
        raise ValueError(f"{BASELINE}: release requires every current migration to be locked")
    if base_ref is not None:
        files, published = base_migrations(app, base_ref)
        if published:
            verify_prefix(current, files)
        elif sorted(current)[:len(files)] != sorted(files):
            raise ValueError("migrations must preserve the development baseline filenames")
        verify_prefix(locked, published)
    return len(current)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-ref", help="preserve this Git ref's migration ordering and released history")
    parser.add_argument("--require-locked", action="store_true")
    args = parser.parse_args()
    try:
        count = check_migrations(APP, args.base_ref, require_locked=args.require_locked)
    except (OSError, ValueError) as error:
        parser.error(str(error))
    print(f"Application migrations: validated {count} file(s)")
