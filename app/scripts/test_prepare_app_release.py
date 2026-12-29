"""Check that release preparation cannot rewrite SDK inputs or pinned dependencies."""

from pathlib import Path
from tempfile import TemporaryDirectory

from check_migrations import check_migrations
from test_check_migrations import fixture, lock, rejects, test_migration_history
from prepare_app_release import APP, DEV, prepare


def test_isolated_version_injection():
    with TemporaryDirectory() as root:
        app = Path(root) / "app"
        app.mkdir()
        manifest = app / "Cargo.toml"
        source = (APP / "Cargo.toml").read_text(encoding="utf-8")
        manifest.write_text(source, encoding="utf-8")
        first = fixture(app)
        assert prepare(app, None) == DEV
        rejects(prepare, app, "app-v1.2.3")
        lock(first)
        for tag in ("v1.2.3", "app-v01.2.3", "app-v1.2.3-rc.01", "app-v0.0.0-dev"):
            try:
                prepare(app, tag)
            except ValueError:
                continue
            raise AssertionError(tag)
        assert manifest.read_text(encoding="utf-8") == source
        assert prepare(app, "app-v1.2.3-rc.1") == "1.2.3-rc.1"
        assert manifest.read_text(encoding="utf-8") == source.replace(DEV, "1.2.3-rc.1", 1)
        try:
            prepare(app, "app-v1.2.3")
        except ValueError:
            return
        raise AssertionError("accepted a non-development manifest")


if __name__ == "__main__":
    check_migrations(APP)
    test_migration_history()
    test_isolated_version_injection()
    print("Application release checks passed")
