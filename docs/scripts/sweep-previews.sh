#!/usr/bin/env bash
set -euo pipefail

branch=${1:-}
TTL_DAYS=${TTL_DAYS:-7}
WORKER_NAME=${WORKER_NAME:-owlagent-docs}
[[ "$TTL_DAYS" =~ ^[1-9][0-9]{0,3}$ ]] || { echo "Invalid ttl_days: $TTL_DAYS" >&2; exit 1; }
now=$(date -u +%s)
cutoff=$((now - TTL_DAYS * 86400))
orphan_cutoff=$((now - 15 * 60))
api="https://api.cloudflare.com/client/v4/accounts/${CLOUDFLARE_ACCOUNT_ID}/workers/workers/${WORKER_NAME}/previews"
alias_script=$(dirname "$0")/preview-alias.sh

cloudflare() {
  curl -q -sS --connect-timeout 5 --max-time 20 -H "Authorization: Bearer ${CLOUDFLARE_API_TOKEN}" "$@"
}

github() {
  timeout --kill-after=2s 20s gh api "$@"
}

branch_inventory() {
  local result
  if ! result=$(github --paginate "repos/${GITHUB_REPOSITORY}/branches" --jq '.[].name') || [[ -z "$result" ]]; then
    echo 'Cannot clean previews without a complete GitHub branch inventory' >&2
    return 1
  fi
  printf '%s\n' "$result"
}

index_branches() {
  local -n index=$1
  local name slug
  index=()
  while IFS= read -r name; do
    slug=$(bash "$alias_script" "$name")
    if [[ ${index[$slug]+present} && ${index[$slug]} != "$name" ]]; then
      index["$slug"]='' # Both branches own the slug; no unique deployment ref.
    else
      index["$slug"]=$name
    fi
  done <<< "$2"
}

# Collect the complete snapshot before taking any action, ordered by stable slug.
previews='[]'
expected_total=-1
for ((page=1; ; page++)); do
  response=$(cloudflare -f "$api?per_page=100&page=$page&order_by=slug&order=asc")
  total=$(jq -er '.result_info.total_count | select(type == "number" and . >= 0 and floor == .)' <<< "$response")
  rows=$(jq -ce 'select(.success == true) | .result | select(type == "array")' <<< "$response")
  if ((page == 1)); then expected_total=$total; fi
  previews=$(jq -c --argjson rows "$rows" '. + $rows' <<< "$previews")
  count=$(jq 'length' <<< "$previews")
  if ((total != expected_total || count > total)) || [[ "$rows" == '[]' && "$count" != "$total" ]]; then
    echo 'Incomplete Cloudflare preview inventory' >&2
    exit 1
  fi
  if ((count == total)); then break; fi
done
rows=$(jq -cr '
  if (unique_by(.slug) | length) != length then error("duplicate preview slug") else .[] end
  | if (.slug | test("^[a-z0-9-]+$")) and (.id | test("^[0-9a-f]{32}$"))
       and ([.created_on, .updated_on, (.deployed_on // .updated_on)] | all(type == "string" and length > 0))
    then . else error("invalid preview metadata") end
' <<< "$previews")

declare -A active=() rechecked=()
if [[ -n "$branch" ]]; then
  target=$(bash "$alias_script" "$branch")
else
  branches=$(branch_inventory)
  index_branches active "$branches"
fi

revision() { jq -ce '[.id, .slug, .created_on, .updated_on, .deployed_on]'; }

# Deactivate only a uniquely matching deployment whose current successful status
# targets the exact deleted Preview URL.
deactivate() {
  local owner=$1 preview=$2 ids id statuses
  local -a matches=()
  [[ -n "$owner" ]] || return 0
  ids=$(github --paginate -X GET "repos/${GITHUB_REPOSITORY}/deployments" \
    -f environment=docs-preview -f ref="$owner" --jq '.[].id') || return 1
  for id in $ids; do
    [[ "$id" =~ ^[0-9]+$ ]] || return 1
    statuses=$(github --paginate --slurp "repos/${GITHUB_REPOSITORY}/deployments/${id}/statuses") || return 1
    if jq -e --argjson preview "$preview" '
      flatten | sort_by(.created_at, .id) | last as $latest
      | $latest.state == "success"
        and ($latest.environment_url | type == "string" and length > 0)
        and any($preview.urls[]?; rtrimstr("/") == ($latest.environment_url | rtrimstr("/")))
    ' <<< "$statuses" >/dev/null; then
      matches+=("$id")
    else
      [[ $? == 1 ]] || return 1
    fi
  done
  if ((${#matches[@]} == 1)); then
    github -X POST "repos/${GITHUB_REPOSITORY}/deployments/${matches[0]}/statuses" \
      -f state=inactive -f description='Cloudflare docs preview removed.' >/dev/null || return 1
  fi
}

{
  printf '### Docs Preview Cleanup (TTL: %sd)\n\n' "$TTL_DAYS"
  printf '| Preview | Action | Reason |\n| --- | --- | --- |\n'
} >> "$GITHUB_STEP_SUMMARY"

while IFS= read -r preview; do
  [[ -n "$preview" ]] || continue
  slug=$(jq -r .slug <<< "$preview")
  # The Worker can also host manually named previews outside the CI namespace.
  [[ "$slug" =~ ^docs-[a-z0-9]+(-[a-z0-9]+)*-[0-9a-f]{20}$ ]] || continue
  [[ -z "$branch" || "$slug" == "$target" ]] || continue
  id=$(jq -r .id <<< "$preview")
  activity=0
  timestamps=$(jq -r '.created_on, .updated_on, (.deployed_on // .updated_on)' <<< "$preview")
  while IFS= read -r ts; do
    epoch=$(date -u -d "$ts" +%s)
    if ((epoch > activity)); then activity=$epoch; fi
  done <<< "$timestamps"

  action=kept reason='' owner=''
  if [[ -n "$branch" ]]; then
    owner=$branch reason='branch deleted'
  elif [[ ! ${active[$slug]+present} ]]; then
    if ((activity < orphan_cutoff)); then reason='orphaned'; fi
  elif ((activity < cutoff)); then
    owner=${active[$slug]} reason='expired'
  fi

  if [[ -n "$reason" ]]; then
    response=$(cloudflare -w $'\n%{http_code}' "$api/$id")
    case ${response##*$'\n'} in
      404) action=absent reason='preview no longer exists' ;;
      200)
        current=$(jq -ce 'select(.success == true) | .result | select(type == "object")' <<< "${response%$'\n'*}")
        if [[ $(revision <<< "$current") != "$(revision <<< "$preview")" ]]; then
          reason='preview changed since snapshot'
        else
          # Git refs change outside the shared preview write queue. Recheck ownership
          # before deleting an orphan or handling a branch deletion event.
          can_delete=true
          if [[ -n "$branch" || "$reason" == orphaned ]]; then
            branches=$(branch_inventory)
            if [[ -n "$branch" ]]; then
              if grep -Fxq -- "$branch" <<< "$branches"; then
                can_delete=false reason='branch exists again'
              fi
            else
              index_branches rechecked "$branches"
              if [[ ${rechecked[$slug]+present} ]]; then
                can_delete=false reason='branch now owns preview'
              fi
            fi
          fi
          if [[ "$can_delete" == true ]]; then
            if ! result=$(cloudflare -w $'\n%{http_code}' -X DELETE "$api/$id") ||
              ! { [[ ${result##*$'\n'} == 204 ]] ||
                  { [[ ${result##*$'\n'} == 200 ]] && jq -e '.success == true' <<< "${result%$'\n'*}" >/dev/null; }; }; then
              echo "Could not confirm deletion of '$slug'; not retrying or updating GitHub" >&2
              exit 1
            fi
            action=deleted
            deactivate "$owner" "$current" || echo "Could not deactivate GitHub deployment for '$slug'" >&2
          fi
        fi
        ;;
      *) echo "Could not verify preview '$slug' (HTTP ${response##*$'\n'})" >&2; exit 1 ;;
    esac
  fi
  printf '| `%s` | %s | %s |\n' "$slug" "$action" "${reason:-active or recently deployed}" >> "$GITHUB_STEP_SUMMARY"
done <<< "$rows"
