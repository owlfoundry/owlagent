"""Validate the unlocked development baseline and immutable released history."""

from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from check_migrations import BASELINE, MIGRATIONS, check_migrations, migration_versions
from new_migration import create


def rejects(call, *args, **kwargs):
    try:
        call(*args, **kwargs)
    except ValueError:
        return
    raise AssertionError(f"unexpected success: {call.__name__}")


def fixture(app: Path) -> Path:
    directory = app / MIGRATIONS
    directory.mkdir(parents=True)
    (directory / BASELINE).write_text("{}", encoding="utf-8")
    first = directory / "20260101000001_config.sql"
    first.write_bytes(b"SELECT 1;\n")
    return first


def lock(first: Path, *additional: Path):
    hashes = {path.name: sha256(path.read_bytes()).hexdigest() for path in (first, *additional)}
    (first.parent / BASELINE).write_text(json.dumps(hashes), encoding="utf-8")


def test_migration_history():
    for name in ("001_init.sql", "20260229000000_bad.sql", "20260101000000_bad__name.sql"):
        rejects(migration_versions, [name])
    with TemporaryDirectory() as root:
        app = Path(root) / "app"
        first = fixture(app)
        assert check_migrations(app) == 1
        rejects(check_migrations, app, require_locked=True)
        # A loose Git tree is enough to exercise --base-ref without making a commit.
        def git(*args):
            return subprocess.check_output(["git", *args], cwd=root).decode().strip()
        git("init", "-q")
        git("add", "app")
        development_tree = git("write-tree")
        original = first.read_bytes()
        first.write_bytes(b"SELECT 2;\n")
        assert check_migrations(app, development_tree) == 1
        renamed = first.rename(first.with_name(first.name.replace("config", "renamed")))
        rejects(check_migrations, app, development_tree)
        renamed.rename(first)
        first.write_bytes(original)
        lock(first)
        assert check_migrations(app, require_locked=True) == 1
        rejects(migration_versions, [first.name, first.name.replace("config", "runs")])
        now = datetime(2026, 1, 1, 0, 0, 3, tzinfo=timezone.utc)
        second = create(app, "runs", now)
        rejects(create, app, "duplicate", now)
        assert second.name == "20260101000003_runs.sql"
        assert check_migrations(app) == 2
        rejects(check_migrations, app, require_locked=True)
        first.write_bytes(b"changed")
        rejects(check_migrations, app)
        lock(first)
        git("add", "app")
        tree = git("write-tree")
        assert check_migrations(app, tree) == 2
        second.write_bytes(b"rewritten")
        rejects(check_migrations, app, tree)
        second.write_bytes(b"")
        lock(first, second)
        assert check_migrations(app, tree, require_locked=True) == 2
        original = first.read_bytes()
        first.write_bytes(b"changed again")
        lock(first, second)
        assert check_migrations(app, require_locked=True) == 2
        rejects(check_migrations, app, tree, require_locked=True)
        first.write_bytes(original)
        lock(first, second)
        third = first.parent / "20260101000002_between.sql"
        third.touch()
        rejects(check_migrations, app, tree)
        third.unlink()
        (first.parent / BASELINE).write_text("{}", encoding="utf-8")
        rejects(check_migrations, app, tree)


if __name__ == "__main__":
    test_migration_history()
