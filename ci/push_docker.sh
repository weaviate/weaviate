#!/usr/bin/env bash

set -euo pipefail

PUBLIC_GITHUB_REPOSITORY="weaviate/weaviate"

# Release tags go to Harbor and to the release repo on Docker Hub, branch and PR builds
# to the dev repo. Docker Hub takes images from the public repo only, so a private copy
# of this repo cannot publish there.
docker_repos=()
if [ "$GITHUB_REF_TYPE" == "tag" ]; then
  docker_repos+=("${HARBOR_URL:?must be set to push a release tag}/${HARBOR_PROJECT:?must be set to push a release tag}/weaviate")
fi
if [ "$GITHUB_REPOSITORY" == "$PUBLIC_GITHUB_REPOSITORY" ]; then
  if [ "$GITHUB_REF_TYPE" == "tag" ]; then
    docker_repos+=("semitechnologies/weaviate")
  else
    docker_repos+=("semitechnologies/weaviate-dev")
  fi
fi
if [ "${#docker_repos[@]}" -eq 0 ]; then
  echo "Outside $PUBLIC_GITHUB_REPOSITORY, only release tags push an image."
  exit 1
fi

only_build_amd64=false
only_build_arm64=false
while [[ "$#" -gt 0 ]]; do
  case $1 in
    --amd64-only) only_build_amd64=true;;
    --arm64-only) only_build_arm64=true;;
    --help|-h) printf '%s\n' \
      "Options:"\
      "--amd64-only"\
      "--arm64-only"\
      "--help | -h"; exit 1;;
    *) echo "Unknown parameter passed: $1"; exit 1 ;;
  esac
  shift
done

# Prints the highest stable release among origin's tags and the current version, without "v".
# Reads origin because CI checkouts have no local tags.
function highest_stable_release() {
  local current="${1#v}"
  {
    git ls-remote --tags --refs origin 'v*' \
      | sed -En 's|.*refs/tags/v([0-9]+\.[0-9]+\.[0-9]+)$|\1|p' || return 1
    if [ -n "$current" ]; then
      printf '%s\n' "$current"
    fi
  } | sort -V | tail -n 1
}

# Succeeds if the version is stable and no higher stable tag exists on origin.
function should_tag_latest() {
  local version="$1"
  local highest

  [[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || return 1

  if ! highest="$(highest_stable_release "$version")"; then
    echo "::warning::Not tagging latest: could not list release tags on origin." >&2
    return 1
  fi

  [[ "$version" == "$highest" ]]
}

# Writes one row of the job summary table that push_release starts.
function report_push() {
  local ref="$1" result="$2" digest="$3"
  echo "| $ref | $result | $digest |" >> "$GITHUB_STEP_SUMMARY"
}

# Copies the built image to one tag and reports the result.
function push_tag() {
  local image="$1" ref="$2"

  if ! docker buildx imagetools create -t "$ref" "$image"; then
    echo "::error::Could not push $ref"
    report_push "$ref" "failed" "-"
    return 1
  fi
  report_push "$ref" "pushed" "${image##*@}"
}

# Pushes the built image to every repo, and fails at the end if any push failed.
# Nothing here checks whether the version already exists, so version tags must be
# immutable in both registries. A repo that rejects one keeps its latest tag.
function push_release() {
  local image="$1" version="$2" tag_latest="$3"
  local repo
  local failed=false

  printf '%s\n' "### Release image push" "" "| Tag | Result | Digest |" "| --- | --- | --- |" >> "$GITHUB_STEP_SUMMARY"
  for repo in "${docker_repos[@]}"; do
    if ! push_tag "$image" "${repo}:${version}"; then
      failed=true
      if $tag_latest; then
        report_push "${repo}:latest" "skipped" "-"
      fi
    elif $tag_latest; then
      push_tag "$image" "${repo}:latest" || failed=true
    fi
  done

  [ "$failed" == "false" ]
}

function release() {
  # The repo the Docker report names: Docker Hub if it gets the image, else Harbor.
  DOCKER_REPO="${docker_repos[${#docker_repos[@]}-1]}"

  # for multi-platform build
  if [ "$only_build_amd64" == "false" ] && [ "$only_build_arm64" == "false" ]; then
    docker run --rm --privileged multiarch/qemu-user-static --reset -p yes
  fi

  # Reuse the existing builder, if any. The build sets no remote cache, so only
  # this builder's local cache applies. In the Multi-Arch-Docker-Build job it holds
  # the scanned image, and the amd64 image reuses its `apk upgrade` layer.
  docker buildx inspect >/dev/null 2>&1 || docker buildx create --use

  # Main branch builds include nightly; eligible stable releases include latest.
  # Check latest eligibility before building.
  tag_exact=
  tag_preview=
  tag_preview_semver=
  tag_nightly=

  git_revision=$(echo "$GITHUB_SHA" | cut -c1-7)
  git_branch="$GITHUB_HEAD_REF"
  build_user="ci"
  build_date=$(date -u +"%Y-%m-%dT%H:%M:%SZ")

  # Determine architecture and platform
  arch=""
  if $only_build_amd64; then
    build_platform="linux/amd64"
    arch="amd64"
  elif $only_build_arm64; then
    build_platform="linux/arm64"
    arch="arm64"
  else
    build_platform="linux/amd64,linux/arm64"
  fi

  weaviate_version="$(jq -r '.info.version' < openapi-specs/schema.json)"
  if [ "$GITHUB_REF_TYPE" == "tag" ]; then
      if [ "$GITHUB_REF_NAME" != "v$weaviate_version" ]; then
          echo "The release tag ($GITHUB_REF_NAME) and Weaviate version (v$weaviate_version) are not equal! Can't release."
          return 1
      fi
      tag_exact="${DOCKER_REPO}:${weaviate_version}"
      git_branch="$GITHUB_REF_NAME"
  else
    if [ -n "$arch" ]; then
      tag_preview_semver="${DOCKER_REPO}:${weaviate_version}-${git_revision}.${arch}"
    else
      tag_preview_semver="${DOCKER_REPO}:${weaviate_version}-${git_revision}"
    fi
    pr_title="$(echo -n "$PR_TITLE" | tr '[:upper:]' '[:lower:]' | tr -c -s '[:alnum:]' '-' | sed 's/-$//g')"
    if [ "$pr_title" == "" ]; then
      git_branch="$GITHUB_REF_NAME"
      branch_name="$(echo -n $GITHUB_REF_NAME | sed 's/\//-/g')"
      tag_preview="${DOCKER_REPO}:${branch_name}-${git_revision}"
      weaviate_version="${branch_name}-${git_revision}"
      git_branch="$GITHUB_HEAD_REF"
      if [ "$branch_name" == "main" ]; then
        tag_nightly="${DOCKER_REPO}:nightly"
      fi
    else
      if [ -n "$arch" ]; then
        tag_preview="${DOCKER_REPO}:preview-${pr_title}-${git_revision}.${arch}"
      else
        tag_preview="${DOCKER_REPO}:preview-${pr_title}-${git_revision}"
      fi
      weaviate_version="preview-${pr_title}-${git_revision}"
    fi
  fi

  args=("--build-arg=GIT_REVISION=$git_revision"
        "--build-arg=GIT_BRANCH=$git_branch"
        "--build-arg=BUILD_USER=$build_user"
        "--build-arg=BUILD_DATE=$build_date"
        "--build-arg=CGO_ENABLED=0" # Force-disable CGO for cross-compilation - Fixes segmentation faults on arm64 (https://docs.docker.com/docker-hub/image-library/trusted-content/#alpine-images)
        "--platform=$build_platform"
        "--target=weaviate")

  if [ -n "$tag_exact" ]; then
    # A private release never becomes latest.
    tag_latest=false
    if [ "$GITHUB_REPOSITORY" == "$PUBLIC_GITHUB_REPOSITORY" ] && should_tag_latest "$weaviate_version"; then
      tag_latest=true
    fi

    # Build to a local directory, so every repo gets the same digest and a failed push
    # to one repo does not stop the push to the other.
    build_dir="$(mktemp -d)"
    docker buildx build "${args[@]}" --output "type=oci,dest=$build_dir/image,tar=false" --metadata-file "$build_dir/metadata.json" . || exit 1
    digest="$(jq -er '."containerimage.digest"' "$build_dir/metadata.json")"
    push_release "oci-layout://$build_dir/image@$digest" "$weaviate_version" "$tag_latest" || exit 1
  else
    # Branch and PR builds push their preview tags directly, and main also pushes nightly.
    args+=("--push" "-t=$tag_preview" "-t=$tag_preview_semver")
    if [ -n "$tag_nightly" ]; then
      args+=("-t=$tag_nightly")
    fi
    docker buildx build "${args[@]}" . || exit 1
  fi

  if [ -n "$tag_preview" ]; then
    echo "PREVIEW_TAG=$tag_preview" >> "$GITHUB_OUTPUT"
    echo "PREVIEW_SEMVER_TAG=$tag_preview_semver" >> "$GITHUB_OUTPUT"
  elif [ -n "$tag_exact" ]; then
    echo "PREVIEW_TAG=$tag_exact" >> "$GITHUB_OUTPUT"
    echo "PREVIEW_SEMVER_TAG=$tag_exact" >> "$GITHUB_OUTPUT"
  fi
}

release
