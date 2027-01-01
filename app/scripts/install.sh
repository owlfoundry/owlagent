#!/bin/sh
# Bootstrap OwlAgent into a user-owned bin directory. HTTPS establishes initial trust.
set -eu

mirror=https://dl.owlfoundry.org/owlagent
releases=https://github.com/owlfoundry/owlagent/releases/download
api=https://api.github.com/repos/owlfoundry/owlagent/releases
source=auto
version=
bin_dir=${HOME:?HOME is required}/.local/bin
while [ "$#" -gt 0 ]; do
    case "$1" in
        --source) source=${2:?expected mirror or github} ;;
        --version) version=${2:?expected vX.Y.Z} ;;
        --bin-dir) bin_dir=${2:?expected install directory} ;;
        *) printf '%s\n' "Unknown argument: $1" >&2; exit 2 ;;
    esac
    shift 2
done
case "$source" in auto|mirror|github) ;; *) printf '%s\n' 'Expected --source mirror or github' >&2; exit 2 ;; esac
case "$(uname -m)" in x86_64|amd64) arch=x86_64 ;; aarch64|arm64) arch=aarch64 ;; *) exit 2 ;; esac
case "$(uname -s)" in Linux) os=unknown-linux-gnu ;; Darwin) os=apple-darwin ;; *) exit 2 ;; esac
target=$arch-$os
umask 077
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"; if [ -n "${stage:-}" ]; then rm -f "$stage"; fi' EXIT
trap 'exit 1' HUP INT TERM

valid_tag() {
    case "$1" in v0.0.0-dev|*[!0-9A-Za-z.-]*) return 1 ;; esac
    number='(0|[1-9][0-9]*)'
    identifier="($number|[0-9]*[A-Za-z-][0-9A-Za-z-]*)"
    printf '%s\n' "$1" | LC_ALL=C grep -Eq "^v$number\.$number\.$number(-$identifier(\.$identifier)*)?$"
}
if [ -n "$version" ] && ! valid_tag "$version"; then
    printf '%s\n' 'Expected --version vX.Y.Z' >&2; exit 2
fi

curl_fetch() {
    # Ignore local curl settings so they cannot attach credentials or enable mirror redirects.
    curl -q --fail --silent --show-error --proto '=https' --proto-redir '=https' --connect-timeout 10 --max-time 180 "$@"
}

mirror_fetch() {
    http_status=$(curl_fetch --write-out '%{http_code}' "$@") || return 1
    case "$http_status" in 2??) ;; *) return 1 ;; esac
}

github_latest() {
    command -v python3 >/dev/null 2>&1 || { echo 'Use --version to bootstrap from GitHub without Python 3.' >&2; return 1; }
    page=1
    while [ "$page" -le 5 ]; do
        curl_fetch -o "$tmp/releases.$page" "$api?per_page=100&page=$page" || return 1
        count=$(python3 -c 'import json, sys; print(len(json.load(sys.stdin)))' < "$tmp/releases.$page") || return 1
        [ "$count" -ge 100 ] || break
        page=$((page + 1))
    done
    python3 - "$tmp" <<'PY'
import json
import pathlib
import re
import sys

versions = []
for path in pathlib.Path(sys.argv[1]).glob("releases.*"):
    for entry in json.loads(path.read_bytes()):
        match = re.fullmatch(r"v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)", entry["tag_name"])
        if (match and not (entry["draft"] or entry["prerelease"])
                and any(asset["name"] == "SHA256SUMS" for asset in entry.get("assets", []))):
            versions.append((tuple(map(int, match.groups())), entry["tag_name"]))
if not versions:
    sys.exit("No stable OwlAgent application release found")
print(max(versions)[1])
PY
}

try_origin() {
    origin=$1
    tag=$version
    if [ "$origin" = mirror ]; then
        base=$mirror
        if [ -z "$tag" ]; then
            mirror_fetch "$base/latest" -o "$tmp/latest" || return 1
            IFS=' ' read -r tag pointer rest < "$tmp/latest" || return 1
            case "$tag" in v*-*) return 1 ;; esac
            [ -z "$rest" ] && printf '%s\n' "$pointer" | grep -Eq '^[0-9a-f]{64}$' || return 1
            printf '%s %s\n' "$tag" "$pointer" | cmp -s - "$tmp/latest" || return 1
        fi
        valid_tag "$tag" || return 1
        mirror_fetch "$base/$tag/SHA256SUMS" -o "$tmp/sums" || return 1
    else
        base=$releases
        if [ -z "$tag" ]; then tag=$(github_latest) || return 1; fi
        valid_tag "$tag" || return 1
        curl_fetch --location --max-redirs 4 "$base/$tag/SHA256SUMS" -o "$tmp/sums" || return 1
    fi
    valid_tag "$tag" || return 1
    archive=owlagent-${tag#v}-$target.tar.gz
    expected=$(awk -v file="$archive" '
        NF == 2 {name=$2; sub(/^\*/, "", name); if (name==file) {n++; digest=$1}}
        END {if (n==1) print digest; else exit 1}' "$tmp/sums") || return 1
    printf '%s\n' "$expected" | grep -Eq '^[0-9a-fA-F]{64}$' || return 1
    if [ "$origin" = mirror ]; then
        mirror_fetch "$base/$tag/$archive" -o "$tmp/archive" || return 1
    else
        curl_fetch --location --max-redirs 4 "$base/$tag/$archive" -o "$tmp/archive" || return 1
    fi
    if command -v sha256sum >/dev/null 2>&1; then
        sum=$(sha256sum "$tmp/archive") || return 1
    else
        sum=$(shasum -a 256 "$tmp/archive") || return 1
    fi
    [ "${sum%% *}" = "$(printf '%s' "$expected" | tr 'A-F' 'a-f')" ] || return 1
    tar -xOzf "$tmp/archive" owlagent > "$tmp/owlagent" && [ -s "$tmp/owlagent" ]
}

case "$source" in
    auto) try_origin mirror || { printf '%s\n' 'Mirror unavailable or invalid; trying GitHub Releases.' >&2; try_origin github; } ;;
    *) try_origin "$source" ;;
esac
mkdir -p "$bin_dir"
[ ! -d "$bin_dir/owlagent" ] || { echo "Destination is a directory: $bin_dir/owlagent" >&2; exit 1; }
stage=$(mktemp "$bin_dir/.owlagent.install.XXXXXXXX")
cp "$tmp/owlagent" "$stage"
chmod 755 "$stage"
"$stage" --version
"$stage" __codeact-worker --self-test
mv -f "$stage" "$bin_dir/owlagent"
stage=
printf 'Installed %s at %s\n' "$tag" "$bin_dir/owlagent"
