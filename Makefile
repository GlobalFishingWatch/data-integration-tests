# Install targets for the dit framework + per-pipeline workflow deps.
#
# Three modes of pipeline install (per pipeline):
#   - editable       (make install-<pipeline>)               -- fast inner loop, working tree picks up changes immediately
#   - specific ref   (make install-<pipeline>-ref REF=<ref>) -- reproducible, non-editable, from any committed ref
#   - snapshot       (make snapshot-<pipeline>)              -- auto-snapshot current working tree + install (reproducible inner loop)
#
# PROJECTS defaults to the parent directory of this repo (sibling checkouts).
# Override with PROJECTS=/path or copy .envrc.example -> .envrc.

PROJECTS ?= $(realpath ..)
PIP ?= pip

PIPE_GAPS_DIR    = $(PROJECTS)/pipe-gaps
PORT_VISITS_DIR  = $(PROJECTS)/anchorages_pipeline
PIPE_EVENTS_DIR  = $(PROJECTS)/pipe-events
PIPE_SEGMENT_DIR = $(PROJECTS)/pipe-segment
ENCOUNTERS_DIR   = $(PROJECTS)/encounters_pipeline

# Default --no-deps on -ref / snapshot installs (assumes pipeline's transitive
# deps haven't changed). Set FULLDEPS=1 to drop the flag and let pip reinstall
# the full dep tree -- needed only when the target ref bumped or added a dep.
DEPS_FLAG = $(if $(FULLDEPS),,--no-deps)

# === Per-pipeline apache-beam pins (load-bearing for in-process runners) ===
#
# Each value MUST match the apache-beam version baked into that pipeline's
# canonical published worker image -- the value Beam workers actually run.
# Pipe-gaps' workflows submit IN-PROCESS via dit.runners.dataflow (the
# laptop venv constructs the Beam pipeline graph), so submitter beam must
# equal worker beam or Dataflow rejects the job with "Pipeline construction
# environment and pipeline runtime environment are not compatible". The
# other workflows use dit.runners.docker (submitter is the worker image
# itself -- no laptop-venv beam in the picture), so the pin is "academic"
# for them but kept here for symmetry.
#
# These constants serve BOTH paths:
#   - laptop installs (install-<pipeline> / install-<pipeline>-ref /
#     snapshot-<pipeline>): consumed via the target-specific BEAM_VERSION
#     overrides below + the WITH_BEAM_CONSTRAINT macro that writes a pip
#     --constraint file.
#   - cloud builds (make dit-cloud PIPELINE=<name>): consumed via the
#     `ifeq ($(PIPELINE),...)` block lower down, which sets BEAM_VERSION
#     and threads it into cloudbuild-dit.yaml as the _BEAM_VERSION
#     substitution -- mirror-image of the laptop path.
#
# Symmetry rule: when bumping a pipeline's worker image to a version with a
# different beam pin, bump the constant here too. cloudbuild-dit.yaml's
# substitution declaration has no default value -- it's empty there and the
# Makefile is the single source of truth. See CLAUDE.md "Beam-version pin
# symmetry across laptop and cloud installs" under Working agreements.
# pipe-gaps:v0.17.1 -> apache-beam==2.76.0 (its requirements.txt pins 2.76.0;
# its pyproject.toml requires apache-beam[gcp]~=2.76, gfw-common ~=0.24.2 and
# Python >= 3.12; its Dockerfile copies the Beam 2.76.0 SDK). v0.17.1 is what
# the AIS v5 DAG pins and DIT's default worker image
# (workflows/pipe_gaps/raw_gaps.py, DEFAULT_WORKER_IMAGE). Was 2.71.0 for
# v0.10.0 until 2026-11-27.
PIPE_GAPS_BEAM_VERSION            := 2.76.0
# pipe-anchorages:v5.0.1 -> apache-beam==2.76.0 (its requirements.txt and the
# Beam SDK its Dockerfile copies). v5.0.1 is what production runs and what
# DIT's default overlay image holds (workflows/port_visits/ais.py,
# DEFAULT_OVERLAY_IMAGE). Was 2.69.0 for v4.6.4 until 2026-11-19.
ANCHORAGES_PIPELINE_BEAM_VERSION  := 2.76.0
# pipe-segment:v5.1.0 -> apache-beam==2.71.0 (its requirements.txt; its
# pyproject.toml requires apache-beam[gcp]~=2.71 and Python >= 3.12, and its
# Dockerfile copies the Beam 2.71.0 SDK). v5.1.0 is what the AIS v3 DAG is
# configured for since 2026-11-20 and what DIT's default image holds
# (workflows/pipe_segment/identity_match_key.py, DEFAULT_OVERLAY_IMAGE).
# v5.0.3, which the VMS v5 DAG still pins, has the same Beam pin. Was 2.56.0,
# the pin of v5.0.2, until 2026-11-19: that constraint contradicts the
# requirement of v5.0.3 and later.
PIPE_SEGMENT_BEAM_VERSION         := 2.71.0
# pipe-encounters:v4.4.0 -> apache-beam==2.71.0 (its requirements.txt; its
# pyproject.toml requires apache-beam[gcp]~=2.70 and Python >= 3.12, so the
# default ditbox fits). `pip show apache-beam` in DIT's default image, the
# overlay of v4.4.0 (workflows/encounters/ais.py, DEFAULT_OVERLAY_IMAGE), says
# 2.71.0 too (2026-12-10); its Dockerfile copies the 2.70.0 SDK launcher.
# The workflow's DEFAULT_PIPELINE_BEAM_VERSION must equal this (tests check).
# encounters_pipeline origin/main is v5.1.0 (Python >= 3.13, Beam ~=2.78): an
# install of that checkout needs BEAM_VERSION= on the command line.
ENCOUNTERS_PIPELINE_BEAM_VERSION  := 2.71.0
# pipe-events deliberately omitted: it's a BQ-SQL-via-container pipeline,
# the laptop venv never constructs a Beam graph for it, and no published
# canonical beam version is recorded for the pipe-events image today.
#
# NOTE: don't put `# comment` on the same line as `:= 2.71.0` -- Make keeps
# the trailing spaces before `#` in the value, which leaks into the
# constraint file as `apache-beam==2.71.0  ` (pip mostly tolerates but
# it's a footgun; constants stay clean).

# Target-specific BEAM_VERSION for laptop install targets. Make's
# target-specific-variable mechanism auto-applies the right pin to each
# `make install-<pipeline>` invocation without forcing the caller to pass
# PIPELINE= on the command line (the cloud-path ifeq block below DOES
# require PIPELINE= since it's used by dit-cloud).
install-pipe-gaps install-pipe-gaps-ref snapshot-pipe-gaps:        BEAM_VERSION := $(PIPE_GAPS_BEAM_VERSION)
install-port-visits install-port-visits-ref snapshot-port-visits:  BEAM_VERSION := $(ANCHORAGES_PIPELINE_BEAM_VERSION)
install-pipe-segment install-pipe-segment-ref snapshot-pipe-segment: BEAM_VERSION := $(PIPE_SEGMENT_BEAM_VERSION)
install-encounters install-encounters-ref snapshot-encounters: BEAM_VERSION := $(ENCOUNTERS_PIPELINE_BEAM_VERSION)
# install-all installs four pipelines into one venv (not encounters: its
# workflows run the pipeline in a container and never import it, and its
# checkout's main needs Python 3.13): the only one
# whose laptop submitter actually IS the laptop venv is pipe-gaps (others
# use docker runner), so pin to pipe-gaps' beam version, 2.76.0 since
# 2026-11-27. The other pipelines' package requirements accept it:
# pipe-anchorages v5 requires apache-beam~=2.76, pipe-segment v5.1.0 ~=2.71
# (its requirements.txt pins 2.71.0, but a package install reads
# pyproject.toml). Read, not run: the conflict of the 2.71.0 pin with
# pipe-anchorages v5 (noted here until 2026-11-27) should be gone, unless
# pipe-events' requirements exclude 2.76.
install-all: BEAM_VERSION := $(PIPE_GAPS_BEAM_VERSION)

# Helper: write a beam==$(BEAM_VERSION) constraint file to a temp path,
# run the command in $1 (which must reference $$CONSTRAINT for the file
# path), and clean up on exit. Single-shell recipe with `\` continuations
# so $$CONSTRAINT survives between lines.
#
# Uses POSIX `mktemp` rather than bash `<(echo ...)` process substitution
# because Make recipes run under /bin/sh by default and dash/ash don't
# implement <(...). The trap fires on shell exit, including the implicit
# exit at end-of-recipe; the temp file is removed even if the install
# fails. `set -e` ensures any failed step (mktemp, echo, the inner pip
# command) aborts the recipe rather than silently continuing.
define WITH_BEAM_CONSTRAINT
	@set -e; \
	test -n "$(BEAM_VERSION)" || { echo "BEAM_VERSION not set for target $@ (no per-target override)" >&2; exit 1; }; \
	CONSTRAINT=$$(mktemp -t dit-beam-constraint.XXXXXXXX); \
	trap "rm -f $$CONSTRAINT" EXIT; \
	echo "apache-beam==$(BEAM_VERSION)" > $$CONSTRAINT; \
	$(1)
endef

.PHONY: install \
    install-pipe-gaps install-port-visits install-pipe-events install-pipe-segment install-encounters install-all \
    install-pipe-gaps-ref install-port-visits-ref install-pipe-events-ref install-pipe-segment-ref install-encounters-ref \
    snapshot-pipe-gaps snapshot-port-visits snapshot-pipe-events snapshot-pipe-segment snapshot-encounters \
    clean-snapshot clean-snapshots \
    publish-ditbox dit-cloud dit-cancel

# === Framework only ===

install:
	$(PIP) install -e ".[dev]"

# === Editable installs (active dev) ===
#
# Beam-pinned for pipe-gaps / port-visits / pipe-segment via target-specific
# BEAM_VERSION overrides above + WITH_BEAM_CONSTRAINT. pipe-events skips
# the pin (no canonical beam version recorded for its image; it's a
# BQ-SQL-via-container pipeline whose laptop venv never constructs Beam).

install-pipe-gaps:
	$(call WITH_BEAM_CONSTRAINT,$(PIP) install --constraint $$CONSTRAINT -e ".[dev]" -e "$(PIPE_GAPS_DIR)")

install-port-visits:
	$(call WITH_BEAM_CONSTRAINT,$(PIP) install --constraint $$CONSTRAINT -e ".[dev]" -e "$(PORT_VISITS_DIR)")

install-pipe-events:
	$(PIP) install -e ".[dev]" -e "$(PIPE_EVENTS_DIR)"

install-pipe-segment:
	$(call WITH_BEAM_CONSTRAINT,$(PIP) install --constraint $$CONSTRAINT -e ".[dev]" -e "$(PIPE_SEGMENT_DIR)")

# Encounters' workflows never import the pipeline (they run it in a container);
# these targets exist for symmetry with the cloud path, pinned to the Beam of
# DIT's default image (v4.4.0). Check out v4.4.0 first, or pass BEAM_VERSION=.
install-encounters:
	$(call WITH_BEAM_CONSTRAINT,$(PIP) install --constraint $$CONSTRAINT -e ".[dev]" -e "$(ENCOUNTERS_DIR)")

install-all:
	$(call WITH_BEAM_CONSTRAINT,$(PIP) install --constraint $$CONSTRAINT \
	    -e ".[dev]" \
	    -e "$(PIPE_GAPS_DIR)" \
	    -e "$(PORT_VISITS_DIR)" \
	    -e "$(PIPE_EVENTS_DIR)" \
	    -e "$(PIPE_SEGMENT_DIR)")

# === Specific-ref installs (reproducible, non-editable) ===
#
# Constraint is a no-op when DEPS_FLAG = --no-deps (pip resolves nothing
# transitively), but applies cleanly when FULLDEPS=1 reinstalls the full
# dep tree -- which is exactly when the drift risk would otherwise return.

install-pipe-gaps-ref:
	@test -n "$(REF)" || { echo "REF is required: make $@ REF=<sha-or-branch>"; exit 1; }
	$(call WITH_BEAM_CONSTRAINT,$(PIP) install --force-reinstall --constraint $$CONSTRAINT $(DEPS_FLAG) "git+file://$(PIPE_GAPS_DIR)@$(REF)")

install-port-visits-ref:
	@test -n "$(REF)" || { echo "REF is required: make $@ REF=<sha-or-branch>"; exit 1; }
	$(call WITH_BEAM_CONSTRAINT,$(PIP) install --force-reinstall --constraint $$CONSTRAINT $(DEPS_FLAG) "git+file://$(PORT_VISITS_DIR)@$(REF)")

install-pipe-events-ref:
	@test -n "$(REF)" || { echo "REF is required: make $@ REF=<sha-or-branch>"; exit 1; }
	$(PIP) install --force-reinstall $(DEPS_FLAG) "git+file://$(PIPE_EVENTS_DIR)@$(REF)"

install-pipe-segment-ref:
	@test -n "$(REF)" || { echo "REF is required: make $@ REF=<sha-or-branch>"; exit 1; }
	$(call WITH_BEAM_CONSTRAINT,$(PIP) install --force-reinstall --constraint $$CONSTRAINT $(DEPS_FLAG) "git+file://$(PIPE_SEGMENT_DIR)@$(REF)")

install-encounters-ref:
	@test -n "$(REF)" || { echo "REF is required: make $@ REF=<sha-or-branch>"; exit 1; }
	$(call WITH_BEAM_CONSTRAINT,$(PIP) install --force-reinstall --constraint $$CONSTRAINT $(DEPS_FLAG) "git+file://$(ENCOUNTERS_DIR)@$(REF)")

# === Snapshot + install ===
#
# Build a deterministic orphan snapshot of the pipeline checkout's tracked
# state under refs/dit-snapshots/<pipeline>/<commit-short-sha>, push it to
# origin (skipped if the ref already exists), then pip install from that ref.
# Identical tree state -> identical SHA -> cache hits on repeat runs.
#
# Same constraint-passthrough as the -ref targets above: snapshot-install.sh
# forwards extra args verbatim to pip, so `--constraint $$CONSTRAINT` flows
# through. No script-side change required.

snapshot-pipe-gaps:
	$(call WITH_BEAM_CONSTRAINT,scripts/snapshot-install.sh pipe-gaps "$(PIPE_GAPS_DIR)" --constraint $$CONSTRAINT $(DEPS_FLAG))

snapshot-port-visits:
	$(call WITH_BEAM_CONSTRAINT,scripts/snapshot-install.sh anchorages_pipeline "$(PORT_VISITS_DIR)" --constraint $$CONSTRAINT $(DEPS_FLAG))

snapshot-pipe-events:
	scripts/snapshot-install.sh pipe-events "$(PIPE_EVENTS_DIR)" $(DEPS_FLAG)

snapshot-pipe-segment:
	$(call WITH_BEAM_CONSTRAINT,scripts/snapshot-install.sh pipe-segment "$(PIPE_SEGMENT_DIR)" --constraint $$CONSTRAINT $(DEPS_FLAG))

snapshot-encounters:
	$(call WITH_BEAM_CONSTRAINT,scripts/snapshot-install.sh encounters_pipeline "$(ENCOUNTERS_DIR)" --constraint $$CONSTRAINT $(DEPS_FLAG))

# === Cleanup ===
#
# Snapshots live forever by design (bytes-scale, hidden namespace). The
# surgical target below exists only for secret-leak remediation -- e.g. a
# .env file accidentally ended up in a snapshot's tree and got pushed.
#
#   make clean-snapshot PIPELINE=pipe-gaps REF=<sha-or-full-ref>

clean-snapshot:
	@test -n "$(PIPELINE)" || { echo "PIPELINE required: PIPELINE=pipe-gaps | anchorages_pipeline | pipe-events | pipe-segment | encounters_pipeline" >&2; exit 1; }
	@test -n "$(REF)" || { echo "REF required: REF=<sha> or REF=refs/dit-snapshots/<pipeline>/<sha>" >&2; exit 1; }
	@test -d "$(PROJECTS)/$(PIPELINE)" || { echo "pipeline dir not found: $(PROJECTS)/$(PIPELINE)" >&2; exit 1; }
	scripts/clean-snapshot.sh "$(PROJECTS)/$(PIPELINE)" "$(REF)"

# Redirect for muscle-memory: the broad sweep was removed in M-pivot-1.
clean-snapshots:
	@echo "make clean-snapshots was removed in the no-dirty-tree pivot." >&2
	@echo "Snapshots live forever by design (bytes-scale, hidden namespace)." >&2
	@echo "For secret-leak remediation: make clean-snapshot PIPELINE=<name> REF=<sha>" >&2
	@exit 1

# === Cloud Build: ditbox image ===
#
# Builds and pushes the ditbox tooling image used by cloudbuild-dit.yaml runs.
# The build context is the repo root so the Dockerfile can COPY requirements.txt.
#
# Default (Python 3.12): tags :latest and :<short-sha>, the image every run uses.
# DITBOX_PYTHON=3.13: the Python 3.13 variant, tagged :py313 and :py313-<short-sha>.
# It never touches :latest. Runs opt in with `make dit-cloud DITBOX=py313`.
# Needed by pipelines whose releases require Python >= 3.13 (pipe-anchorages
# since v5.1.0, pipe-gaps since v0.18.0).
DITBOX_PYTHON ?= 3.12
DITBOX_VARIANT = $(if $(filter 3.12,$(DITBOX_PYTHON)),,py$(subst .,,$(DITBOX_PYTHON)))

publish-ditbox:
	@echo "$(DITBOX_PYTHON)" | grep -qE '^3\.[0-9]+$$' || { echo "DITBOX_PYTHON must be a minor version like 3.12 or 3.13; got: $(DITBOX_PYTHON)" >&2; exit 1; }
	gcloud builds submit \
	    --config=docker/ditbox/cloudbuild.yaml \
	    --substitutions=_PYTHON_VERSION=$(DITBOX_PYTHON),_TAG=$(or $(DITBOX_VARIANT),latest),_SHA_TAG=$(if $(DITBOX_VARIANT),$(DITBOX_VARIANT)-,)$$(git rev-parse --short HEAD) \
	    .

# === Cloud Build: ad-hoc dit run ===
#
# Submits a dit workflow run to Cloud Build using cloudbuild-dit.yaml. The
# pipeline checkout at $(PROJECTS)/$(PIPELINE) flows through as the build
# source; dit itself is cloned fresh from GitHub at DIT_REF (default main).
#
# Required:
#   WORKFLOW=workflows/<pipeline>/<name>.py
#   PIPELINE=pipe-gaps | anchorages_pipeline | pipe-events | pipe-segment | encounters_pipeline
# Optional:
#   ARGS="..."        # appended verbatim to `dit run <workflow>`
#   REF=<sha-or-tag>  # pipeline ref to install non-editably; empty = editable from source upload
#                      # (encounters: always REF=v4.4.0, the release DIT drives; the
#                      # workflow refuses another commit on its default image)
#   DIT_REF=<ref>     # dit ref to clone (default main)
#   BEAM_VERSION=<x.y.z>  # pin apache-beam to match the worker image's beam version
#                          # (pipe-gaps:v0.17.1 = 2.76.0; pipe-anchorages:v5.0.1 = 2.76.0;
#                          # pipe-segment:v5.1.0 = 2.71.0; pipe-encounters:v4.4.0 =
#                          # 2.71.0). Auto-defaulted below
#                          # per PIPELINE from the constants at the top of this
#                          # Makefile (same values the laptop install targets use).
#   DITBOX=<tag>      # ditbox image tag the run executes in (default latest, Python 3.12).
#                      # DITBOX=py313 for a pipeline ref that requires Python >= 3.13
#                      # (pipe-anchorages >= v5.1.0, pipe-gaps >= v0.18.0); such a ref
#                      # usually needs its own BEAM_VERSION too (pipe-anchorages
#                      # v5.1.1 and PR #184's cd3f9b0 pin 2.78.0).
#
# Example:
#   make dit-cloud \
#       PIPELINE=anchorages_pipeline \
#       WORKFLOW=workflows/port_visits/ais.py \
#       ARGS="--runner dataflow --parallel"
# (port visits runs DIT's default overlay image; for a pipe-anchorages commit
# not merged into origin/main, add --image-tag and --worker-image with an
# overlay image of that commit, see docker/overlays/pipe-anchorages-temp-dataset/.)

# Per-pipeline default for BEAM_VERSION on the cloud path. Override by
# passing BEAM_VERSION=x.y.z on the make command line. Empty -> no
# constraint (uv picks newest matching ~=; expect SDK-version mismatch
# errors unless the workflow runs locally via --runner docker).
#
# Values come from the constants at the top of this Makefile (also used
# by the laptop install targets via target-specific BEAM_VERSION), so a
# pipe-gaps worker-image bump that changes the beam pin is a one-place
# constant update -- both laptop and cloud paths track in lockstep.
ifeq ($(PIPELINE),pipe-gaps)
  BEAM_VERSION ?= $(PIPE_GAPS_BEAM_VERSION)
endif
ifeq ($(PIPELINE),anchorages_pipeline)
  BEAM_VERSION ?= $(ANCHORAGES_PIPELINE_BEAM_VERSION)
endif
ifeq ($(PIPELINE),pipe-segment)
  BEAM_VERSION ?= $(PIPE_SEGMENT_BEAM_VERSION)
endif
ifeq ($(PIPELINE),encounters_pipeline)
  BEAM_VERSION ?= $(ENCOUNTERS_PIPELINE_BEAM_VERSION)
endif

# Resolve the pipeline_commit on the laptop (where git-push creds live) and
# always thread it into the build as _PIPELINE_COMMIT, so the in-cloud workflow
# NEVER attempts a snapshot/push from the builder (it has no push creds):
#   - REF set      -> the resolved short sha of that committed ref.
#   - dirty (no REF) -> auto-snapshot via scripts/snapshot.sh
#                       (refs/dit-snapshots/<pipeline>/<sha>) and record the
#                       snapshot's short sha. REQUIRE_CLEAN=1 errors instead.
#   - clean (no REF) -> HEAD short sha.
# The build still uploads the (byte-identical) working tree as its source;
# _PIPELINE_COMMIT only changes what the workflow records as pipeline_commit.
#
# _UNREVIEWED (not-merged-into-origin/main) is ALSO resolved here, for the same
# reason: the builder can't fetch the pipeline's (SSH) origin to run the
# ancestor check itself, so it would treat every cloud run as unreviewed --
# wasting a worker-image build for a reviewed ref and breaking its cache reuse.
# `merge-base --is-ancestor` against a freshly-fetched origin/main gives the
# right answer on the laptop; a snapshot orphan / unmerged ref is correctly
# not-an-ancestor -> unreviewed. Defaults to true (build-when-unsure) if the
# check can't run.
#
# Fire-and-forget by default: `gcloud builds submit --async` uploads the source
# + creates the build, then returns immediately with a build id (the cold
# worker-image build + Dataflow run happen cloud-side, so your laptop is free in
# seconds). Pass WAIT=1 to stream logs and block on the result instead -- needed
# when you want the build's exit code (CI) or to watch/debug a run live.
ASYNC_FLAG = $(if $(WAIT),,--async)

dit-cloud:
	@test -n "$(WORKFLOW)" || { echo "WORKFLOW required: WORKFLOW=workflows/..." >&2; exit 1; }
	@test -n "$(PIPELINE)" || { echo "PIPELINE required: anchorages_pipeline | pipe-gaps | pipe-events | pipe-segment | encounters_pipeline" >&2; exit 1; }
	@test -d "$(PROJECTS)/$(PIPELINE)" || { echo "pipeline dir not found: $(PROJECTS)/$(PIPELINE)" >&2; exit 1; }
	@if [ -n "$(DITBOX)" ] && [ "$(DITBOX)" != latest ] && [ "$(origin BEAM_VERSION)" = file ]; then \
	    echo "DITBOX=$(DITBOX) needs an explicit BEAM_VERSION: the per-pipeline default ($(BEAM_VERSION)) is the pin of the 3.12-era release; a ref that needs another ditbox usually pins a newer Beam (pipe-anchorages v5.1.1 and PR #184's cd3f9b0: 2.78.0). Pass BEAM_VERSION=x.y.z, or BEAM_VERSION= for none." >&2; \
	    exit 1; \
	fi
	@PIPELINE_COMMIT=""; \
	if [ -n "$(REF)" ]; then \
	    PIPELINE_COMMIT=$$(git -C "$(PROJECTS)/$(PIPELINE)" rev-parse --short "$(REF)"); \
	elif [ -n "$$(git -C "$(PROJECTS)/$(PIPELINE)" status --porcelain --untracked-files=no)" ]; then \
	    if [ -n "$(REQUIRE_CLEAN)" ]; then \
	        echo "error: $(PIPELINE) checkout is dirty and REQUIRE_CLEAN=1 was set." >&2; \
	        echo "       commit + push, or drop REQUIRE_CLEAN to auto-snapshot." >&2; \
	        exit 1; \
	    fi; \
	    echo ">>> $(PIPELINE) checkout is dirty; auto-snapshotting..." >&2; \
	    SNAP_REF=$$(scripts/snapshot.sh "$(PIPELINE)" "$(PROJECTS)/$(PIPELINE)"); \
	    PIPELINE_COMMIT=$$(git -C "$(PROJECTS)/$(PIPELINE)" rev-parse --short "$$SNAP_REF"); \
	    echo ">>> snapshot pipeline_commit=$$PIPELINE_COMMIT" >&2; \
	else \
	    PIPELINE_COMMIT=$$(git -C "$(PROJECTS)/$(PIPELINE)" rev-parse --short HEAD); \
	fi; \
	UNREVIEWED=true; \
	git -C "$(PROJECTS)/$(PIPELINE)" fetch --quiet origin main 2>/dev/null || true; \
	if git -C "$(PROJECTS)/$(PIPELINE)" merge-base --is-ancestor "$$PIPELINE_COMMIT" origin/main 2>/dev/null; then \
	    UNREVIEWED=false; \
	fi; \
	echo ">>> pipeline_commit=$$PIPELINE_COMMIT unreviewed=$$UNREVIEWED ditbox=$(or $(DITBOX),latest)" >&2; \
	gcloud builds submit $(ASYNC_FLAG) \
	    --config=cloudbuild-dit.yaml \
	    --ignore-file=$(CURDIR)/.gcloudignore \
	    --substitutions="^@@^_WORKFLOW=$(WORKFLOW)@@_PIPELINE=$(PIPELINE)@@_ARGS=$(ARGS)@@_REF=$(REF)@@_DIT_REF=$(or $(DIT_REF),main)@@_BEAM_VERSION=$(BEAM_VERSION)@@_PIPELINE_COMMIT=$$PIPELINE_COMMIT@@_UNREVIEWED=$$UNREVIEWED@@_DITBOX_IMAGE=gcr.io/world-fishing-827/dit/ditbox:$(or $(DITBOX),latest)" \
	    "$(PROJECTS)/$(PIPELINE)"

# === Run cleanup: cancel a run's Dataflow jobs + drop its output tables ===
#
# Cancels all sibling modes of a run (they share the per-run 12-hex RUN_ID,
# stamped as the dit_run_id Dataflow label + recorded on every dit_runs row).
# Dataflow jobs are discovered by that label; output tables come off the rows
# (table-level deletes only -- never a dataset). Marks the rows cancelled.
# Idempotent.
#
# Required:
#   RUN_ID=<12-hex>   # the run_id= the workflow logs at startup
# Optional:
#   REGION=<region>   # Dataflow region to search; defaults to DIT_DATAFLOW_REGION then us-central1
#
# Example:
#   make dit-cancel RUN_ID=a1b2c3d4e5f6

dit-cancel:
	@test -n "$(RUN_ID)" || { echo "RUN_ID required: make dit-cancel RUN_ID=<12-hex run id>" >&2; exit 1; }
	dit cache-cancel "$(RUN_ID)" $(if $(REGION),--region "$(REGION)",)
