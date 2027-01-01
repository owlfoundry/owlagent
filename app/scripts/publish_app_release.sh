#!/usr/bin/env bash
# Publish a previously verified OwlAgent bundle. Versioned objects are write-once.
set -euo pipefail

bundle=$1
notes=$2
tag=$3
prerelease=$4
: "${R2_ENDPOINT:?missing R2 endpoint}" "${R2_BUCKET:?missing R2 bucket}"
: "${AWS_ACCESS_KEY_ID:?missing R2 access key}" "${AWS_SECRET_ACCESS_KEY:?missing R2 secret key}"
export AWS_REQUEST_CHECKSUM_CALCULATION=when_required AWS_RESPONSE_CHECKSUM_VALIDATION=when_required
export AWS_DEFAULT_REGION=auto AWS_PAGER=""

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
aws_r2() {
    aws s3api "$@" --endpoint-url "$R2_ENDPOINT" --bucket "$R2_BUCKET" --no-cli-pager
}

immutable() {
    local file=$1 name=${1##*/} content_type=$2 key
    key="owlagent/$tag/$name"
    if aws_r2 put-object --key "$key" --body "$file" --content-type "$content_type" \
        --cache-control 'public, max-age=31536000, immutable' --if-none-match '*' > /dev/null 2> "$work/error"; then
        return
    fi
    # A previous/uncertain write is complete only when the stored bytes match.
    if ! aws_r2 get-object --key "$key" "$work/existing" > /dev/null 2> "$work/error" ||
        ! cmp -s "$file" "$work/existing"; then
        printf 'Cannot publish immutable object %s; any existing bytes must match.\n' "$key" >&2
        return 1
    fi
}

archives=("$bundle"/*.tar.gz "$bundle"/*.tar.zst "$bundle"/*.zip)
installers=("$bundle/install.sh" "$bundle/install.ps1")
assets=("${archives[@]}" "${installers[@]}" "$bundle/SHA256SUMS" "$bundle/release-manifest.sig" "$bundle/release-manifest.json")

exists=false
if gh api --include "repos/$GITHUB_REPOSITORY/releases/tags/$tag" > "$work/release" 2> "$work/error"; then
    exists=true
    mkdir "$work/github"
    patterns=()
    for file in "${assets[@]}"; do patterns+=(--pattern "${file##*/}"); done
    gh release download "$tag" --repo "$GITHUB_REPOSITORY" --dir "$work/github" "${patterns[@]}"
    for file in "${assets[@]}"; do cmp "$file" "$work/github/${file##*/}"; done
else
    read -r status < "$work/release" || true
    if [[ ! "$status" =~ ^HTTP/[0-9.]+[[:blank:]]404([[:space:]]|$) ]]; then
        echo 'Could not determine whether the GitHub Release exists; nothing was published.' >&2
        exit 1
    fi
    # The REST tag endpoint only finds published releases. Check for drafts before
    # treating the tag as available; a failed query is not evidence of absence.
    if ! gh api graphql -f owner="${GITHUB_REPOSITORY%%/*}" -f name="${GITHUB_REPOSITORY#*/}" \
        -f tag="$tag" -f query='query($owner: String!, $name: String!, $tag: String!) {
          repository(owner: $owner, name: $name) { release(tagName: $tag) { isDraft } }
        }' > "$work/draft" 2> "$work/error" ||
        ! jq -e '.errors == null and (.data.repository | type == "object" and has("release") and .release == null)' \
            "$work/draft" > /dev/null; then
        echo 'Could not rule out an existing GitHub Release or draft; nothing was published.' >&2
        exit 1
    fi
fi

# Fence every archive and installer before committing any of their bytes. A different build must
# not fill gaps from a previous partial upload with mismatched release assets.
immutable "$bundle/SHA256SUMS" text/plain
immutable "$bundle/release-manifest.sig" application/json
for file in "${archives[@]}"; do
    immutable "$file" application/octet-stream
done
for file in "${installers[@]}"; do
    immutable "$file" text/plain
done
immutable "$bundle/release-manifest.json" application/json

if [[ "$exists" == false ]]; then
    flags=()
    if [[ "$prerelease" == true ]]; then flags+=(--prerelease); fi
    gh release create "$tag" --repo "$GITHUB_REPOSITORY" --verify-tag \
        --title "OwlAgent $tag" --notes-file "$notes" "${flags[@]}" "${assets[@]}"
fi

state=$(gh release view "$tag" --repo "$GITHUB_REPOSITORY" --json isDraft,isPrerelease \
    --jq '[.isDraft, .isPrerelease] | @tsv')
if [[ "$state" != "false"$'\t'"$prerelease" ]]; then
    echo 'GitHub Release is not published with the expected visibility; resolve it before advancing latest.' >&2
    exit 1
fi
if [[ "$prerelease" == true ]]; then exit 0; fi

publish_root_installers() {
    local file
    for file in "${installers[@]}"; do
        aws_r2 put-object --key "owlagent/${file##*/}" --body "$file" \
            --content-type 'text/plain; charset=utf-8' \
            --cache-control 'no-cache' > /dev/null 2> "$work/error"
    done
}

# Only advance the stable pointer; a lower-version rerun must not undo a newer release.
for attempt in 1 2 3; do
    if match=$(aws_r2 get-object --key owlagent/latest "$work/latest" --query ETag --output text 2> "$work/error"); then
        read -r current digest extra < "$work/latest"
        if [[ ! "$current" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ||
            ! "$digest" =~ ^[0-9a-f]{64}$ || -n "$extra" ]]; then
            echo 'Invalid existing stable pointer.' >&2
            exit 1
        fi
        if ! cmp -s "$work/latest" <(printf '%s %s\n' "$current" "$digest"); then
            echo 'Invalid existing stable pointer.' >&2
            exit 1
        fi
        if [[ "$current" == "$tag" ]]; then
            cmp "$bundle/latest" "$work/latest"
            publish_root_installers
            exit
        fi
        greatest=$(printf '%s\n' "$tag" "$current" | LC_ALL=C sort -V | tail -n 1)
        if [[ "$greatest" != "$tag" ]]; then exit 0; fi
        condition=(--if-match "$match")
    elif grep -Eq '\((NoSuchKey|404)\)' "$work/error"; then
        condition=(--if-none-match '*')
    else
        echo 'Could not read the stable pointer from R2.' >&2
        exit 1
    fi
    if aws_r2 put-object --key owlagent/latest --body "$bundle/latest" --content-type text/plain \
        --cache-control 'no-cache' "${condition[@]}" > /dev/null 2> "$work/error"; then
        publish_root_installers
        exit 0
    fi
    printf 'Stable pointer write did not complete on attempt %s.\n' "$attempt" >&2
done
exit 1
