# ditbox -- tooling layer for dit Cloud Build runs.
#
# Contents:
#   - Python, 3.12 by default (build arg PYTHON_VERSION). A second variant on 3.13
#     (tag :py313) serves pipelines whose releases require it: pipe-anchorages
#     requires Python >= 3.13 since v5.1.0, pipe-gaps since v0.18.0. Runs choose it
#     with `make dit-cloud DITBOX=py313`; the default :latest stays on 3.12.
#     `make publish-ditbox DITBOX_PYTHON=3.13` builds the variant.
#   - git, make, curl, gnupg
#   - gcloud CLI (incl. bq) for BigQuery operations in workflows
#   - docker CLI (talks to the build VM's docker daemon through
#     /var/run/docker.sock. cloudbuild-dit.yaml declares no volume for it:
#     Cloud Build itself makes the daemon's socket available to every build
#     step. Containers started this way are siblings of the build step, not
#     nested inside it; see the `--network=cloudbuild` notes in
#     cloudbuild-dit.yaml.)
#   - dit's own runtime deps pre-installed (so the runtime `pip install dit` is a no-op for them)
#
# Deliberately NOT baked in:
#   - dit itself -- cloned fresh per run from a configurable ref so iteration on dit changes
#     is testable in Cloud Build without rebuilding the image.
#   - pipeline deps (pipe-gaps / anchorages_pipeline / pipe-events) -- installed per-run by
#     the workflow's --binding ref.

ARG PYTHON_VERSION=3.12
FROM python:${PYTHON_VERSION}-slim

ENV DEBIAN_FRONTEND=noninteractive \
    PIP_NO_CACHE_DIR=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        git \
        gnupg \
        make \
 && rm -rf /var/lib/apt/lists/*

RUN curl -fsSL https://packages.cloud.google.com/apt/doc/apt-key.gpg \
        | gpg --dearmor -o /usr/share/keyrings/cloud.google.gpg \
 && echo "deb [signed-by=/usr/share/keyrings/cloud.google.gpg] https://packages.cloud.google.com/apt cloud-sdk main" \
        > /etc/apt/sources.list.d/google-cloud-sdk.list \
 && apt-get update \
 && apt-get install -y --no-install-recommends google-cloud-cli \
 && rm -rf /var/lib/apt/lists/*

RUN curl -fsSL https://download.docker.com/linux/debian/gpg \
        | gpg --dearmor -o /usr/share/keyrings/docker.gpg \
 && echo "deb [signed-by=/usr/share/keyrings/docker.gpg] https://download.docker.com/linux/debian bookworm stable" \
        > /etc/apt/sources.list.d/docker.list \
 && apt-get update \
 && apt-get install -y --no-install-recommends \
        docker-ce-cli \
        docker-compose-plugin \
 && rm -rf /var/lib/apt/lists/*

# gitleaks: pre-push credential scanner used by scripts/snapshot.sh before
# the snapshot ref is pushed to the pipeline repo's origin. Defense-in-depth
# on top of the `git add -u` (tracked-files-only) safety default. Pinned for
# reproducibility; bump intentionally when a new release brings a desired
# change. See: https://github.com/gitleaks/gitleaks
RUN curl -fsSL "https://github.com/gitleaks/gitleaks/releases/download/v8.30.1/gitleaks_8.30.1_linux_x64.tar.gz" \
        | tar -xz -C /usr/local/bin gitleaks \
 && chmod +x /usr/local/bin/gitleaks \
 && gitleaks version

# uv is used by cloudbuild-dit.yaml for the per-run pipeline install. It
# resolves and installs much faster than pip (~10x on cold cache), which is
# the bottleneck for short Cloud Build runs. Pinned to the system Python via
# the `--system` flag when invoked.
# Version-pinned for reproducibility; bump intentionally when a new uv brings
# a desired change.
RUN pip install --no-cache-dir uv==0.11.15

COPY requirements.txt /tmp/dit-requirements.txt
RUN pip install -r /tmp/dit-requirements.txt \
 && rm /tmp/dit-requirements.txt

WORKDIR /workspace

CMD ["bash"]
