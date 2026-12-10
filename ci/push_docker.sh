#!/usr/bin/env bash

set -euo pipefail

DOCKER_REPO_WEAVIATE="semitechnologies/weaviate"

only_build_amd64=false
only_build_arm64=false
push_by_digest=false
merge_digests=false
while [[ "$#" -gt 0 ]]; do
  case $1 in
    --amd64-only) only_build_amd64=true;;
    --arm64-only) only_build_arm64=true;;
    --push-by-digest) push_by_digest=true;;
    --merge) merge_digests=true;;
    --help|-h) printf '%s\n' \
      "Options:"\
      "--amd64-only"\
      "--arm64-only"\
      "--push-by-digest  with --amd64-only or --arm64-only: push the image untagged and"\
      "                  write its digest to \$DIGEST_DIR/<arch>"\
      "--merge           tag one multi-arch image from the digests in \$DIGEST_DIR"\
      "--help | -h"; exit 1;;
    *) echo "Unknown parameter passed: $1"; exit 1 ;;
  esac
  shift
done

if $push_by_digest && [ "$only_build_amd64" == "$only_build_arm64" ]; then
  echo "--push-by-digest needs exactly one of --amd64-only and --arm64-only"; exit 1
fi
if $merge_digests && { $push_by_digest || $only_build_amd64 || $only_build_arm64; }; then
  echo "--merge takes no other option"; exit 1
fi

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
  DOCKER_REPO=$DOCKER_REPO_WEAVIATE

  # for multi-platform build
  if [ "$only_build_amd64" == "false" ] && [ "$only_build_arm64" == "false" ] && [ "$merge_digests" == "false" ]; then
    docker run --rm --privileged multiarch/qemu-user-static --reset -p yes
  fi

  # Reuse the existing builder, if any. The build sets no remote cache, so only
  # this builder's local cache applies. In the amd64 Multi-Arch-Docker-Build job it
  # holds the scanned image, and the pushed image reuses its `apk upgrade` layer.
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
    # Cap slug at 80 chars: Docker's tag limit is 128 and preview tags append a
    # sha/arch suffix. Re-strip after cut, since it can leave a new trailing dash.
    pr_title="$(echo -n "$PR_TITLE" | tr '[:upper:]' '[:lower:]' | tr -c -s '[:alnum:]' '-' | sed 's/-$//g' | cut -c1-80 | sed 's/-$//g')"
    if [ "$pr_title" == "" ]; then
      git_branch="$GITHUB_REF_NAME"
      # Same 80-char cap as pr_title above (Docker tag limit).
      branch_name="$(echo -n $GITHUB_REF_NAME | sed 's/\//-/g' | cut -c1-80 | sed 's/-$//g')"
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

  build_args=("--build-arg=GIT_REVISION=$git_revision"
        "--build-arg=GIT_BRANCH=$git_branch"
        "--build-arg=BUILD_USER=$build_user"
        "--build-arg=BUILD_DATE=$build_date"
        "--build-arg=CGO_ENABLED=0" # Force-disable CGO for cross-compilation - Fixes segmentation faults on arm64 (https://docs.docker.com/docker-hub/image-library/trusted-content/#alpine-images)
        "--platform=$build_platform"
        "--target=weaviate")

  if $push_by_digest; then
    push_digest
    return
  fi

  tags=()
  if [ -n "$tag_exact" ]; then
    # exact tag on main
    tags+=("$tag_exact")
    if should_tag_latest "$weaviate_version"; then
      tags+=("${DOCKER_REPO}:latest")
    fi
  fi
  if [ -n "$tag_preview" ]; then
    # preview tag on PR builds
    tags+=("$tag_preview")
    tags+=("$tag_preview_semver")
    if [ -n "$tag_nightly" ]; then
      tags+=("$tag_nightly")
    fi
  fi

  if $merge_digests; then
    tag_merged_image
  else
    args=("${build_args[@]}" "--push")
    for tag in "${tags[@]}"; do
      args+=("-t=$tag")
    done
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

# Pushes the single-platform image untagged, so it is never visible under a tag
# before --merge combines both platforms.
function push_digest() {
  local digest_dir=${DIGEST_DIR?DIGEST_DIR is required with --push-by-digest}
  local metadata_file
  metadata_file=$(mktemp)

  docker buildx build "${build_args[@]}" \
    --output="type=image,name=${DOCKER_REPO},push-by-digest=true,name-canonical=true,push=true" \
    --metadata-file="$metadata_file" . || exit 1

  local digest
  digest=$(jq -r '."containerimage.digest"' < "$metadata_file")
  if [[ ! "$digest" =~ ^sha256:[0-9a-f]{64}$ ]]; then
    echo "No image digest in the build metadata: $(cat "$metadata_file")"
    return 1
  fi
  mkdir -p "$digest_dir"
  echo "$digest" > "$digest_dir/$arch"
  echo "Pushed ${DOCKER_REPO}@${digest} ($arch)"
}

# imagetools copies each platform's index, provenance attestation included,
# which `docker manifest create` cannot do.
function tag_merged_image() {
  local digest_dir=${DIGEST_DIR?DIGEST_DIR is required with --merge}
  local sources=() platform digest
  for platform in amd64 arm64; do
    digest=$(cat "$digest_dir/$platform" 2>/dev/null || true)
    if [[ ! "$digest" =~ ^sha256:[0-9a-f]{64}$ ]]; then
      echo "Missing or invalid $platform digest in $digest_dir"
      return 1
    fi
    sources+=("${DOCKER_REPO}@${digest}")
  done

  local tag_args=()
  for tag in "${tags[@]}"; do
    tag_args+=("--tag=$tag")
  done
  echo "Tagging ${sources[*]} as ${tags[*]}"
  docker buildx imagetools create "${tag_args[@]}" "${sources[@]}" || exit 1
  docker buildx imagetools inspect "${tags[0]}" || echo "::warning::Could not inspect ${tags[0]}"
}

release
