#!/usr/bin/env bash
set -euo pipefail

repo="repos/$GITHUB_REPOSITORY"
version_tag="v$(jq -er '.["."]' .release-please-manifest.json)"

require_current_main() {
  test "$(gh api "$repo/commits/main" --jq .sha)" = "$GITHUB_SHA"
}

draft_id() {
  gh api --paginate --slurp "$repo/releases?per_page=100" |
    jq -r --arg tag "$version_tag" '[.[][] | select(.tag_name == $tag) | .id] | first // empty'
}

tag_commit() {
  gh api "$repo/commits/$version_tag" --jq .sha
}

verify_release() {
  require_current_main
  test "$RELEASE_SHA" = "$GITHUB_SHA"
  test "$TAG" = "$version_tag"
  test "$(tag_commit)" = "$GITHUB_SHA"
  test -n "$(draft_id)"
}

publish_image() {
  local image="ghcr.io/${GITHUB_REPOSITORY,,}" source_image="cuemesh-ci:$GITHUB_SHA"
  local digest push_log
  printf '%s' "$GH_TOKEN" | docker login ghcr.io --username "$GITHUB_ACTOR" --password-stdin
  gzip -dc release-assets/cuemesh-linux-amd64-image.tar.gz | docker load
  test "$(docker image inspect "$source_image" --format '{{index .Config.Labels "org.opencontainers.image.revision"}}')" = "$GITHUB_SHA"
  docker tag "$source_image" "$image:$TAG"
  push_log="$(mktemp)"
  if ! docker push "$image:$TAG" 2>&1 | tee "$push_log"; then
    if grep -Fq 'permission_denied: write_package' "$push_log"; then
      echo "::error title=GHCR package access denied::Grant this repository Write under the existing package's Manage Actions access, then rerun the failed release-assets job."
    fi
    rm -f "$push_log"
    return 1
  fi
  rm -f "$push_log"
  digest="$(docker image inspect "$image:$TAG" --format '{{index .RepoDigests 0}}')"
  [[ "$digest" == "$image@sha256:"* && "${digest##*:}" =~ ^[a-f0-9]{64}$ ]]
  docker pull "$digest"
  test "$(docker image inspect "$digest" --format '{{.Id}}')" = "$(docker image inspect "$source_image" --format '{{.Id}}')"
  bash scripts/smoke_container.sh docker "$digest"
  printf '%s\n' "$digest" > release-assets/cuemesh-image-digest.txt
}

sync_assets() (
  cd release-assets
  local release_id="$1"
  shift
  local remote expected names file hash current
  remote="$(gh api --paginate --slurp "$repo/releases/$release_id/assets?per_page=100" | jq -c 'add')"
  expected="$(printf '%s\n' "$@" | jq -Rn '[inputs]')"
  # Only a draft containing recognized asset names is eligible for automatic recovery.
  jq -e --argjson expected "$expected" \
    '[.[].name] - $expected | length == 0' <<<"$remote" >/dev/null
  for file in "$@"; do
    hash="$(sha256sum "$file")"
    hash="sha256:${hash%% *}"
    current="$(jq -c --arg name "$file" '.[] | select(.name == $name)' <<<"$remote")"
    if [[ -n "$current" ]]; then
      if jq -e --arg hash "$hash" '.state == "uploaded" and .digest == $hash' <<<"$current" >/dev/null; then
        continue
      fi
      gh release upload "$TAG" --repo "$GITHUB_REPOSITORY" --clobber "$file"
    else
      gh release upload "$TAG" --repo "$GITHUB_REPOSITORY" "$file"
    fi
  done

  remote="$(gh api --paginate --slurp "$repo/releases/$release_id/assets?per_page=100" | jq -c 'add')"
  for file in "$@"; do
    hash="$(sha256sum "$file")"
    printf '%s\t%s\n' "$file" "sha256:${hash%% *}"
  done | sort > "$RUNNER_TEMP/expected-assets"
  names="$(jq -br '.[] | select(.state == "uploaded") | [.name, .digest] | @tsv' <<<"$remote" | sort)"
  diff -u "$RUNNER_TEMP/expected-assets" <(printf '%s\n' "$names")
  test "$(jq 'length' <<<"$remote")" = "$#"
)

case "$1" in
  find)
    # An older build may finish after the next PR reaches main. Skip only
    # confirmed superseded commits. API failures must still fail the job.
    main_sha="$(gh api "$repo/commits/main" --jq .sha)"
    [[ "$main_sha" =~ ^[0-9a-f]{40}$ ]] || { echo "Invalid main SHA" >&2; exit 1; }
    if [[ "$main_sha" != "$GITHUB_SHA" ]]; then
      echo "::notice::Skipping release for superseded commit $GITHUB_SHA"
      echo "current=false" >> "$GITHUB_OUTPUT"
      exit 0
    fi
    echo "current=true" >> "$GITHUB_OUTPUT"
    found="$(draft_id)"
    if [[ -n "$found" && "$(tag_commit)" == "$GITHUB_SHA" ]]; then
      printf 'tag=%s\nsha=%s\n' "$version_tag" "$GITHUB_SHA" >> "$GITHUB_OUTPUT"
    fi
    ;;
  publish)
    verify_release
    release_id="$(draft_id)"
    archives=(
      "cuemesh-$TAG-windows-x86_64.zip"
      "cuemesh-$TAG-linux-x86_64.tar.gz"
      "cuemesh-$TAG-macos-aarch64.tar.gz"
      "cuemesh-$TAG-web-chat.zip"
      cuemesh-linux-amd64-image.tar.gz
    )
    assets=()
    (
      cd release-assets
      for file in "${archives[@]}"; do
        hash="$(sha256sum "$file")"
        test "${hash%% *}  $file" = "$(cat "$file.sha256")"
      done
    )
    for file in "${archives[@]}"; do assets+=("$file" "$file.sha256"); done
    publish_image
    sync_assets "$release_id" "${assets[@]}" cuemesh-image-digest.txt
    verify_release
    test "$(draft_id)" = "$release_id"
    gh release edit "$TAG" --repo "$GITHUB_REPOSITORY" --draft=false
    ;;
  *)
    echo "Usage: $0 find|publish" >&2
    exit 2
    ;;
esac
