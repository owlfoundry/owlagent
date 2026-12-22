#!/usr/bin/env python3
"""Validate OwlAgent Conventional Commit PR titles."""

import argparse
import re
import sys

ALLOWED_TYPES = set("feat fix docs refactor perf test build ci chore revert style".split())
ALLOWED_SCOPES = set("core model storage envd harness stream facade spec docs repo all".split())
TITLE = re.compile(r"([a-z]+)\(([a-z]+(?:\+[a-z]+)*)\)!?: ([^\r\n]+)")


def validate_title(title: str) -> None:
    if title != title.strip():
        raise ValueError("title must not have leading or trailing whitespace")
    match = TITLE.fullmatch(title)
    if not match:
        raise ValueError("expected '<type>(<scope>[+<scope>...])[!]: <summary>' on one line")

    change_type, scope_group, summary = match.groups()
    if change_type not in ALLOWED_TYPES:
        raise ValueError(f"unknown type {change_type!r}; allowed: {', '.join(sorted(ALLOWED_TYPES))}")
    scopes = scope_group.split("+")
    if len(set(scopes)) != len(scopes):
        raise ValueError("scopes must be distinct")
    if "all" in scopes and len(scopes) > 1:
        raise ValueError("scope 'all' cannot be combined with other scopes")
    if set(scopes) - ALLOWED_SCOPES:
        raise ValueError(f"unknown scope; allowed: {', '.join(sorted(ALLOWED_SCOPES))}")
    if not summary[0].islower() or summary.endswith("."):
        raise ValueError("start the summary with a lowercase letter and omit the trailing period")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("title")
    args = parser.parse_args()
    try:
        validate_title(args.title)
    except ValueError as error:
        print(f"invalid pull request title: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
