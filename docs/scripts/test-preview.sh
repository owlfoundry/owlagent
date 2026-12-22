#!/usr/bin/env bash
set -euo pipefail
scripts=$(dirname "$0")
alias_for() { bash "$scripts/preview-alias.sh" "$1"; }
alias=$(alias_for feat/foo/bar)
[[ "$alias" == "$(alias_for feat/foo/bar)" ]]
[[ "$alias" != "$(alias_for feat/foo-bar)" && "$alias" != "$(alias_for feat/Foo/bar)" ]]
long=$(alias_for feat/very-long-branch-name-with-an-extra-suffix)
[[ ${#long} -le 38 && "$long" =~ ^docs-[a-z0-9]+(-[a-z0-9]+)*-[0-9a-f]{20}$ ]]

sandbox=$(mktemp -d)
trap 'rm -rf "$sandbox"' EXIT
export PATH="$sandbox:$PATH" GITHUB_REPOSITORY=fixture/fixture WORKER_NAME=owlagent-docs TTL_DAYS=7
export CLOUDFLARE_API_TOKEN=fixture CLOUDFLARE_ACCOUNT_ID=fixture GITHUB_STEP_SUMMARY="$sandbox/summary"
export HISTORY="$sandbox/history" ACTIVE_ALIAS="$alias" REAL_DATE
REAL_DATE=$(command -v date)
export ACTIVE_ID=00000000000000000000000000000001 ORPHAN_ID=00000000000000000000000000000002
export FRESH_ID=00000000000000000000000000000003 MANUAL_ID=00000000000000000000000000000004
export ACTIVE_URL="https://$alias-owlagent-docs.example.workers.dev"
cat > "$sandbox/date" <<'STUB'
#!/usr/bin/env bash
if [[ "$*" == '-u +%s' ]]; then
  exec "$REAL_DATE" -u -d '2026-12-01T12:00:00Z' +%s
fi
exec "$REAL_DATE" "$@"
STUB
cat > "$sandbox/gh" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
case "$*" in
  'api --paginate repos/fixture/fixture/branches --jq .[].name')
    echo branches >> "$HISTORY"
    echo main
    [[ "$MODE" != incomplete-branches ]] || exit 1
    if [[ "$MODE" != deleted && "$MODE" != delete-uncertain ]]; then echo feat/foo/bar; fi
    if [[ "$MODE" == branch-appears && $(grep -c '^branches$' "$HISTORY") -gt 1 ]]; then echo feat/orphan; fi
    ;;
  'api --paginate -X GET repos/fixture/fixture/deployments -f environment=docs-preview -f ref=feat/foo/bar --jq .[].id')
    echo 12; echo 13 ;;
  'api --paginate --slurp repos/fixture/fixture/deployments/'*'/statuses')
    id=${4%/statuses}
    url='https://other.example.workers.dev'
    if [[ "${id##*/}" == 12 || "$MODE" == ambiguous ]]; then url="$ACTIVE_URL/"; fi
    jq -nc --arg url "$url" '[[{id:1,created_at:"2026-12-01T00:00:00Z",state:"success",environment_url:$url}]]'
    ;;
  'api -X POST repos/fixture/fixture/deployments/'*'/statuses -f state=inactive '*)
    id=${4%/statuses}; echo "inactive:${id##*/}" >> "$HISTORY" ;;
  *) echo "Unexpected GitHub call: $*" >&2; exit 99 ;;
esac
STUB
cat > "$sandbox/curl" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
url=${!#}
base='https://api.cloudflare.com/client/v4/accounts/fixture/workers/workers/owlagent-docs/previews'
[[ "$url" == "$base"* ]]
make_preview() {
  jq -nc --arg id "$1" --arg slug "$2" --arg date "$3" --arg url "${4:-}" \
    '{id:$id,slug:$slug,created_on:$date,updated_on:$date,deployed_on:$date,urls:[$url]}'
}
old='2026-11-20T00:00:00Z'; recent='2026-11-30T12:00:00Z'; just_now='2026-12-01T11:59:00Z'
if [[ "$MODE" == ttl || "$MODE" == ambiguous ]]; then active_age=$old; else active_age=$recent; fi
active=$(make_preview "$ACTIVE_ID" "$ACTIVE_ALIAS" "$active_age" "$ACTIVE_URL")
orphan=$(make_preview "$ORPHAN_ID" "$(bash "$ALIAS_SCRIPT" feat/orphan)" "$recent")
fresh=$(make_preview "$FRESH_ID" "$(bash "$ALIAS_SCRIPT" feat/fresh)" "$just_now")
manual=$(make_preview "$MANUAL_ID" feat-manual "$old")
case "$url" in
  "$base"\?*)
    page=${url#*&page=}; page=${page%%&*}; echo "page:$page" >> "$HISTORY"
    case "$MODE" in
      failed-page)
        [[ "$page" == 1 ]] || exit 22
        jq -nc --argjson row "$orphan" '{success:true,result:[$row],result_info:{total_count:2}}' ;;
      deleted|recreated|delete-uncertain|already-absent|changed|ttl|ambiguous)
        jq -nc --argjson row "$active" '{success:true,result:[$row],result_info:{total_count:1}}' ;;
      *)
        printf '%s\n' "$active" "$orphan" "$fresh" "$manual" | jq -cs '{success:true,result:.,result_info:{total_count:length}}' ;;
    esac ;;
  "$base"/*)
    id=${url##*/}
    if [[ "$*" == *' -X DELETE '* ]]; then
      echo "delete:$id" >> "$HISTORY"
      [[ "$MODE" != delete-uncertain ]] || exit 28
      printf '{"success":true}\n200'
    else
      echo "read:$id" >> "$HISTORY"
      if [[ "$MODE" == already-absent ]]; then printf '{}\n404'; exit; fi
      case "$id" in
        "$ACTIVE_ID")
          if [[ "$MODE" == changed ]]; then jq --arg ts "$just_now" '.deployed_on=$ts' <<< "$active"; else echo "$active"; fi ;;
        "$ORPHAN_ID") echo "$orphan" ;;
        *) exit 99 ;;
      esac | jq -c '{success:true,result:.}'
      printf '200'
    fi ;;
  *) exit 99 ;;
esac
STUB
export ALIAS_SCRIPT="$scripts/preview-alias.sh"
chmod +x "$sandbox/date" "$sandbox/gh" "$sandbox/curl"

run() {
  export MODE=$1
  shift
  : > "$HISTORY"
  : > "$GITHUB_STEP_SUMMARY"
  bash "$scripts/sweep-previews.sh" "$@"
}
no_mutations() { ! grep -E '^(delete|inactive):' "$HISTORY"; }

for mode in incomplete-branches failed-page; do
  if run "$mode" > "$sandbox/output" 2>&1; then
    echo "Cleanup accepted an incomplete inventory: $mode" >&2
    exit 1
  fi
  no_mutations
done
run success
[[ $(grep '^delete:' "$HISTORY") == "delete:$ORPHAN_ID" ]]
run branch-appears
no_mutations
grep -q 'branch now owns preview' "$GITHUB_STEP_SUMMARY"
run recreated feat/foo/bar
no_mutations
grep -q 'branch exists again' "$GITHUB_STEP_SUMMARY"
run changed feat/foo/bar
no_mutations
grep -q 'preview changed since snapshot' "$GITHUB_STEP_SUMMARY"
run already-absent feat/foo/bar
no_mutations
run deleted feat/foo/bar
[[ $(grep '^delete:' "$HISTORY") == "delete:$ACTIVE_ID" ]]
[[ $(grep '^inactive:' "$HISTORY") == 'inactive:12' ]]
run ttl
[[ $(grep '^delete:' "$HISTORY") == "delete:$ACTIVE_ID" ]]
[[ $(grep '^inactive:' "$HISTORY") == 'inactive:12' ]]
run ambiguous
[[ $(grep '^delete:' "$HISTORY") == "delete:$ACTIVE_ID" ]]
! grep -q '^inactive:' "$HISTORY"
if run delete-uncertain feat/foo/bar > "$sandbox/output" 2>&1; then exit 1; fi
[[ $(grep '^delete:' "$HISTORY") == "delete:$ACTIVE_ID" ]]
! grep -q '^inactive:' "$HISTORY"
grep -q 'not retrying or updating GitHub' "$sandbox/output"
printf 'Preview aliases, safe cleanup, and deployment status checks passed\n'
