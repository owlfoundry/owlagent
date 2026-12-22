#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C
branch=${1:?expected a branch name}
slug=$(printf '%s' "$branch" | tr '[:upper:]' '[:lower:]' | sed -E 's/[^a-z0-9]+/-/g; s/^-+//; s/-+$//')
digest=$(printf '%s' "$branch" | sha256sum)
prefix=${slug:0:12}
prefix=${prefix%-}
printf 'docs-%s-%s\n' "${prefix:-branch}" "${digest:0:20}"
