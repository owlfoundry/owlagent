#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 2 || ! -f "$1" || -z "$2" ]]; then
  printf 'usage: %s <Cargo.toml> <expected-release-version>\n' "$0" >&2
  exit 2
fi

manifest="$1"
expected_version="$2"
registry_token="${CARGO_REGISTRY_TOKEN:-}"
unset CARGO_REGISTRY_TOKEN

# Cargo resolves the inherited version and any configured target directory.
metadata=$(cargo metadata --locked --no-deps --format-version=1 --manifest-path "$manifest")
package_metadata=$(python3 -c '
import json, pathlib, sys
metadata = json.load(sys.stdin)
manifest = pathlib.Path(sys.argv[1]).resolve()
package = next(p for p in metadata["packages"] if pathlib.Path(p["manifest_path"]).resolve() == manifest)
print(package["name"])
print(package["version"])
print(metadata["target_directory"])
' "$manifest" <<< "$metadata")
{
  IFS= read -r package
  IFS= read -r version
  IFS= read -r target_dir
} <<< "$package_metadata"
archive="$target_dir/package/${package}-${version}.crate"

if [[ "$version" == '0.0.0-dev' || "$version" != "$expected_version" ]]; then
  printf 'refusing to publish %s %s (expected release version %s)\n' "$package" "$version" "$expected_version" >&2
  exit 1
fi

metadata_file=$(mktemp)
trap 'rm -f "$metadata_file"' EXIT

check_crates_io() {
  curl --silent --show-error --max-time 15 --retry 2 \
    --user-agent 'owlagent-release (https://github.com/owlfoundry/owlagent)' \
    --output "$metadata_file" --write-out '%{http_code}' \
    "https://crates.io/api/v1/crates/${package}/${version}"
}

verify_checksum() {
  cargo package --registry crates-io --locked --allow-dirty --no-verify --manifest-path "$manifest"
  if ! python3 -c '
import hashlib, json, sys
with open(sys.argv[1], "rb") as archive:
    expected = hashlib.file_digest(archive, "sha256").hexdigest()
sys.exit(expected != json.load(sys.stdin)["version"]["checksum"])
' "$archive" < "$metadata_file"; then
    printf 'published %s %s checksum does not match this source package\n' "$package" "$version" >&2
    exit 1
  fi
  printf '%s %s is visible on crates.io with the expected checksum\n' "$package" "$version"
}

max_attempts=6
for ((attempt=1; attempt<=max_attempts; attempt++)); do
  status=$(check_crates_io)
  case "$status" in
    200) verify_checksum; exit 0 ;;
    404) ;;
    *)
      printf 'crates.io returned HTTP %s while checking %s %s\n' "$status" "$package" "$version" >&2
      exit 1
      ;;
  esac

  : "${registry_token:?a crates.io Trusted Publishing token is required}"
  if CARGO_REGISTRY_TOKEN="$registry_token" cargo publish --registry crates-io --locked --allow-dirty --manifest-path "$manifest"; then
    break
  fi
  if ((attempt == max_attempts)); then
    # Even a failed client exit can follow a successful registry operation.
    if [[ "$(check_crates_io)" == '200' ]]; then
      verify_checksum
      exit 0
    fi
    printf 'failed to publish %s %s after %s attempts\n' "$package" "$version" "$max_attempts" >&2
    exit 1
  fi
  delay=$((attempt * 10))
  printf 'publish attempt %s for %s %s failed; retrying in %ss for index propagation\n' \
    "$attempt" "$package" "$version" "$delay" >&2
  sleep "$delay"
done

# The next crate may resolve this version from the sparse index. Wait for the
# public API and let the next publish's bounded retries cover sparse-index lag.
for ((probe=0; probe<24; probe++)); do
  if [[ "$(check_crates_io)" == '200' ]]; then
    verify_checksum
    exit 0
  fi
  sleep 5
done

printf 'published %s %s but its crates.io version is not visible yet\n' "$package" "$version" >&2
exit 1
