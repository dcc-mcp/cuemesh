#!/usr/bin/env bash
set -euo pipefail

# No GitHub credentials or network access are needed for these checks.
export GITHUB_REPOSITORY=fixture/cuemesh
export GITHUB_SHA=1111111111111111111111111111111111111111
export GITHUB_OUTPUT
GITHUB_OUTPUT="$(mktemp)"
trap 'rm -f "$GITHUB_OUTPUT"' EXIT
export tag
tag="v$(jq -er '.["."]' .release-please-manifest.json)"

gh() {
  case "$*" in
    "api repos/$GITHUB_REPOSITORY/commits/main --jq .sha")
      echo "$main_sha"
      return "$api_status"
      ;;
    "api --paginate --slurp repos/$GITHUB_REPOSITORY/releases?per_page=100")
      [[ "$main_sha" == "$GITHUB_SHA" ]] || return 2
      printf '[[{"tag_name":"%s","id":17}]]\n' "$release_tag"
      ;;
    "api repos/$GITHUB_REPOSITORY/commits/$tag --jq .sha")
      echo "$tag_sha"
      ;;
    *) echo "Unexpected gh command" >&2; return 2 ;;
  esac
}
export -f gh

select_release() {
  : > "$GITHUB_OUTPUT"
  local main_sha="$1" release_tag="$2" tag_sha="$3" api_status="$4"
  export main_sha release_tag tag_sha api_status
  bash scripts/release_assets.sh find
}

older=2222222222222222222222222222222222222222
select_release "$older" "$tag" "$GITHUB_SHA" 0
[[ "$(cat "$GITHUB_OUTPUT")" == "current=false" ]]
select_release "$GITHUB_SHA" other "$older" 0
[[ "$(cat "$GITHUB_OUTPUT")" == "current=true" ]]
select_release "$GITHUB_SHA" "$tag" "$older" 0
[[ "$(cat "$GITHUB_OUTPUT")" == "current=true" ]]
select_release "$GITHUB_SHA" "$tag" "$GITHUB_SHA" 0
[[ "$(cat "$GITHUB_OUTPUT")" == "$(printf 'current=true\ntag=%s\nsha=%s' "$tag" "$GITHUB_SHA")" ]]
if select_release "$GITHUB_SHA" "$tag" "$GITHUB_SHA" 1; then
  echo "Failed API call accepted" >&2
  exit 1
fi
[[ ! -s "$GITHUB_OUTPUT" ]]
if select_release "" "$tag" "$GITHUB_SHA" 0 2>/dev/null; then
  echo "Empty main SHA accepted" >&2
  exit 1
fi
[[ ! -s "$GITHUB_OUTPUT" ]]
echo 'Release selection checks passed'
