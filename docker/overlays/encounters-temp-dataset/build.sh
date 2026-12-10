#!/usr/bin/env bash
# Rebuild (and optionally push) DIT's overlay of pipe-encounters v4.4.0: the published
# release image with temp_dataset.patch applied to five files of its installed package.
#
# Usage: build.sh [--push]
#
# Image: gcr.io/world-fishing-827/dit/encounters:v4.4.0-temp-dataset-<patch8>
# (dit namespace only; never gfw-int-infrastructure or prod-shaped paths). <patch8> is
# the first 8 hex characters of the patch's sha256. The image in use,
# ...-temp-dataset-d2536aaf, was built on 2026-07-30 from a scratch directory whose
# patch file is lost; this recipe rebuilds the same five files (checked byte for byte
# on 2026-12-10), under its own tag.
#
# v4.4.0 only: the base is the published v4.4.0 image, pinned by digest. For other
# code, apply the patch to its src/pipe_encounters and build its own Dockerfile.
#
# Needs only docker: the five files come out of the base image itself, so no
# encounters_pipeline checkout is involved. Fails before building if the patch does
# not apply, and during the build if the self-check in the Dockerfile fails.
set -euo pipefail

if [[ $# -gt 1 || ( $# -eq 1 && "$1" != "--push" ) ]]; then
  echo "usage: $0 [--push]" >&2
  exit 2
fi
push="${1:-}"

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
base="us-central1-docker.pkg.dev/gfw-int-infrastructure/core/pipe-encounters:v4.4.0@sha256:742e7fc63634b083d7aaa1ea250c1fccdf7453cf00f0d8289fb35dd5894083b4"
pkg="/usr/local/lib/python3.12/site-packages/pipe_encounters"
files=(
  transforms/readers.py
  options/create_options.py
  options/merge_options.py
  create_raw_pipeline.py
  merge_pipeline.py
)

context="$(mktemp -d)"
container=""
cleanup() {
  if [[ -n "$container" ]]; then docker rm "$container" > /dev/null; fi
  rm -rf "$context"
}
trap cleanup EXIT

echo "==> pulling ${base}"
docker pull --quiet "$base" > /dev/null

echo "==> extracting the five files from the base image"
container="$(docker create "$base")"
for f in "${files[@]}"; do
  mkdir -p "$context/src/$(dirname "$f")"
  docker cp "$container:$pkg/$f" "$context/src/$f"
done

echo "==> applying temp_dataset.patch"
(cd "$context/src" && git apply --check "$here/temp_dataset.patch" && git apply "$here/temp_dataset.patch")
cp "$here/Dockerfile" "$context/Dockerfile"

patch_sha="$(sha256sum "$here/temp_dataset.patch" | cut -c1-8)"
image="gcr.io/world-fishing-827/dit/encounters:v4.4.0-temp-dataset-${patch_sha}"

echo "==> building ${image}"
docker build \
  --build-arg BASE="$base" \
  --label "dit.overlay=encounters-temp-dataset" \
  --label "dit.patch_sha256_8=${patch_sha}" \
  -t "$image" "$context"

echo "==> checks inside the image"
docker run --rm --entrypoint python "$image" -c \
  "import apache_beam; assert apache_beam.__version__ == '2.71.0', apache_beam.__version__"
docker run --rm --entrypoint pipe-encounters "$image" create_raw_encounters --help \
  | grep -- --temp_dataset > /dev/null
echo "    Beam 2.71.0, console script and --temp_dataset OK"

if [[ "$push" == "--push" ]]; then
  echo "==> pushing ${image}"
  docker push "$image"
  digest="$(docker inspect --format '{{index .RepoDigests 0}}' "$image")"
  echo "pushed: ${digest}"
else
  echo "built (not pushed): ${image}"
fi
