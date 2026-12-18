#!/usr/bin/env bash

set -euo pipefail

PUBLIC_GITHUB_REPOSITORY="weaviate/weaviate"

# Succeeds if a release tag already has its image in the repo. Exits on any error
# other than "not found", so an unreachable registry is not mistaken for a missing image.
function release_image_exists() {
  local ref="$1:${GITHUB_REF_NAME#v}"
  local out

  [ "$GITHUB_REF_TYPE" == "tag" ] || return 1
  if out="$(docker buildx imagetools inspect "$ref" 2>&1 >/dev/null)"; then
    echo "$ref already exists, skipping it."
    return 0
  fi
  if [[ "$out" == *": not found"* ]]; then
    return 1
  fi
  echo "::error::Could not check whether $ref exists: $out" >&2
  exit 1
}

# Release tags go to Harbor. Docker Hub takes images from the public repo only, so a
# private copy of this repo cannot publish there.
# buildx pushes in this order and stops at the first error: with Harbor first, a
# failed Harbor push leaves the Docker Hub tags untouched.
# A repo that already holds the release image is left out, so a failed push can be rerun.
docker_repos=()
if [ "$GITHUB_REF_TYPE" == "tag" ]; then
  harbor_repo="${HARBOR_URL:?must be set to push a release tag}/${HARBOR_PROJECT:?must be set to push a release tag}/weaviate"
  if ! release_image_exists "$harbor_repo"; then
    docker_repos+=("$harbor_repo")
  fi
fi
if [ "$GITHUB_REPOSITORY" == "$PUBLIC_GITHUB_REPOSITORY" ] && ! release_image_exists "semitechnologies/weaviate"; then
  docker_repos+=("semitechnologies/weaviate")
fi
if [ "${#docker_repos[@]}" -eq 0 ]; then
  if [ "$GITHUB_REF_TYPE" == "tag" ]; then
    echo "$GITHUB_REF_NAME is already pushed to every repo."
    exit 0
  fi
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
  # Check latest eligibility before building, then push all selected tags together.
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
        "--target=weaviate"
        "--push")

  tags=()
  if [ -n "$tag_exact" ]; then
    # exact tag on main
    tags+=("$tag_exact")
    # A private release never becomes latest.
    if [ "$GITHUB_REPOSITORY" == "$PUBLIC_GITHUB_REPOSITORY" ] && should_tag_latest "$weaviate_version"; then
      tags+=("${DOCKER_REPO}:latest")
    fi
  fi
  if [ -n "$tag_preview" ]; then
    # preview tag on PR builds
    tags+=("$tag_preview" "$tag_preview_semver")
    if [ -n "$tag_nightly" ]; then
      tags+=("$tag_nightly")
    fi
  fi
  for repo in "${docker_repos[@]}"; do
    for tag in "${tags[@]}"; do
      args+=("-t=${repo}:${tag#"${DOCKER_REPO}:"}")
    done
  done

  docker buildx build "${args[@]}" . || exit 1

  if [ -n "$tag_preview" ]; then
    echo "PREVIEW_TAG=$tag_preview" >> "$GITHUB_OUTPUT"
    echo "PREVIEW_SEMVER_TAG=$tag_preview_semver" >> "$GITHUB_OUTPUT"
  elif [ -n "$tag_exact" ]; then
    echo "PREVIEW_TAG=$tag_exact" >> "$GITHUB_OUTPUT"
    echo "PREVIEW_SEMVER_TAG=$tag_exact" >> "$GITHUB_OUTPUT"
  fi
}

release
