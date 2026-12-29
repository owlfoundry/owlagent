#!/usr/bin/env python3
"""Create a new application SQL migration using the current UTC timestamp."""

import argparse
from datetime import datetime, timezone
from pathlib import Path

from check_migrations import APP, MIGRATIONS, check_migrations, migration_versions


def create(app: Path, slug: str, now: datetime) -> Path:
    check_migrations(app)
    directory = app / MIGRATIONS
    name = f"{now.astimezone(timezone.utc):%Y%m%d%H%M%S}_{slug}.sql"
    version = migration_versions([name])[name]
    if version <= max(migration_versions(p.name for p in directory.iterdir()).values()):
        raise ValueError("UTC timestamp must follow the latest migration")
    path = directory / name
    path.touch(exist_ok=False)
    return path


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("slug")
    try:
        print(create(APP, parser.parse_args().slug, datetime.now(timezone.utc)))
    except (OSError, ValueError) as error:
        parser.error(str(error))
