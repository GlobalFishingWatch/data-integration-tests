#!/usr/bin/env bash
# Build (and optionally push) a DIT overlay image of pipe-anchorages: an exact commit
# plus the temp-dataset patch, built from the repo's own Dockerfile `prod` target.
#
# Usage: build.sh <pipe-anchorages repo dir> <commit-ish> <label> [--push]
#   label  short name for what the commit is, e.g. "v5.1.1" or "pr184"
#
# Image: gcr.io/world-fishing-827/dit/pipe-anchorages:<label>-<commit7>-temp-dataset-<patch8>
# (dit namespace only; never gfw-int-infrastructure or prod-shaped paths).
# workflows/port_visits/ais.py reads <commit7> from the tag to decide whether the image
# knows port-visits' --incremental (pipe-anchorages PR #184).
#
# One patch per pipe-anchorages generation (the read sites differ): the script uses the
# first of PATCHES that applies to the commit, and fails if none does.
#
# Fails before building if no patch applies, and after building if the self-check
# (verify_overlay.py) fails inside the image, so a broken overlay never ships.
set -euo pipefail

if [[ $# -lt 3 || $# -gt 4 || ( $# -eq 4 && "$4" != "--push" ) ]]; then
  echo "usage: $0 <pipe-anchorages repo dir> <commit-ish> <label> [--push]" >&2
  exit 2
fi

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="$1"
ref="$2"
label="$3"
push="${4:-}"

# Newest generation first. temp_dataset_incremental.patch: pipe-anchorages PR #184 (head
# cd3f9b0, written against 2bc6bde; port-visits reads through pipelines/port_visits/dag.py
# too, four reads).
# temp_dataset.patch: v5.0.1 to v5.1.1 (three reads).
PATCHES=(temp_dataset_incremental.patch temp_dataset.patch)

if [[ ! "$label" =~ ^[a-z0-9][a-z0-9.-]*$ ]]; then
  echo "label must be lowercase [a-z0-9.-]; got: $label" >&2
  exit 2
fi

commit="$(git -C "$repo" rev-parse --verify "${ref}^{commit}")"

context="$(mktemp -d)"
trap 'rm -rf "$context"' EXIT

echo "==> exporting ${commit} from ${repo}"
git -C "$repo" archive "$commit" | tar -x -C "$context"

patch=""
for candidate in "${PATCHES[@]}"; do
  if (cd "$context" && git apply --check "$here/$candidate" 2>/dev/null); then
    patch="$candidate"
    break
  fi
done
if [[ -z "$patch" ]]; then
  echo "no patch applies to ${commit}; tried: ${PATCHES[*]}" >&2
  echo "a BigQuery read site changed upstream: write a patch for this generation" >&2
  exit 1
fi

patch_sha="$(sha256sum "$here/$patch" | cut -c1-8)"
image="gcr.io/world-fishing-827/dit/pipe-anchorages:${label}-${commit:0:7}-temp-dataset-${patch_sha}"

echo "==> applying ${patch}"
(cd "$context" && git apply "$here/$patch")

echo "==> building ${image} (target prod)"
docker build --target prod \
  --label "dit.overlay=pipe-anchorages-temp-dataset" \
  --label "dit.pipeline_commit=${commit}" \
  --label "dit.patch=${patch}" \
  --label "dit.patch_sha256_8=${patch_sha}" \
  -t "$image" "$context"

echo "==> self-check inside the image"
docker run --rm \
  -v "$here/verify_overlay.py:/tmp/verify_overlay.py:ro" \
  --entrypoint python "$image" /tmp/verify_overlay.py --patch "$patch"
docker run --rm --entrypoint pipe-anchorages "$image" port-visits --help > /dev/null
echo "    pipe-anchorages console script OK"

if [[ "$push" == "--push" ]]; then
  echo "==> pushing ${image}"
  docker push "$image"
  digest="$(docker inspect --format '{{index .RepoDigests 0}}' "$image")"
  echo "pushed: ${digest}"
else
  echo "built (not pushed): ${image}"
fi
