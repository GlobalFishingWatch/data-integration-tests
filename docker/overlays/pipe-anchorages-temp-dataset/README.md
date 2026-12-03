# pipe-anchorages temp-dataset overlay

Test-only patch that lets DIT run pipe-anchorages on Dataflow as `automated-testing@`. It is **never** proposed upstream (decision 2026-10-22, PIPELINE-4699; confirmed 2026-11-19).

Since 2026-11-19 an overlay image is the **default image** of the port-visits workflows: `workflows/port_visits/ais.py` runs the overlay of pipe-anchorages v5.0.1, the version production runs, as both submitter and worker. See "Default image" below, and [`workflows/port_visits/README.md`](../../../workflows/port_visits/README.md) for how the workflows use it.

**Status (2026-11-25):** the default image is built and self-checked, but no Dataflow job has run on it yet. The images that have run on Dataflow are the two October images below (PIPELINE-4690).

**2026-12-02:** a second patch generation, `temp_dataset_incremental.patch`, for pipe-anchorages PR #184 (incremental port visits). Both images of that test are pushed since 2026-12-03, and nothing has run on them yet; see "The images of the pipe-anchorages PR #184 test" below.

## Why it exists

Port visits reads BigQuery with queries (joins and filters), not plain table reads. Beam's `ReadFromBigQuery` stages every query result in a table inside a temporary dataset, then exports that table to GCS. Unless the transform is given an existing dataset (`temp_dataset=`), Beam creates `beam_temp_dataset_<hex>` in the pipeline project. DIT's service account deliberately has no `bigquery.datasets.create`.

Nothing outside the code can redirect this, which was verified on 2026-10-22:

- Beam v2.76.0 (the version pipe-anchorages pins, still at v5.0.1) has no pipeline option or environment variable for it; the only input is the transform argument.
- The Python Dataflow runner adds nothing; its job-environment `dataset` field is hard-coded and unused by the read path.
- Prod confirms it: every Beam query job in the last three days wrote to its own fresh `beam_temp_dataset_<hex>`.
- No GFW pipeline exposes the option; pipe-gaps gets it from DIT's in-process DAG-factory injection, encounters from an overlay.

Re-checked on 2026-11-19 at pipe-anchorages v5.0.1 and gfw-common v0.25.0: neither has a staging-dataset option.

The old v4.6.4 CLI's `--temp_dataset` only ever existed on DIT's local patch branch. DIT dropped that CLI on 2026-11-19.

## What the patches do

One patch per pipe-anchorages generation, because the read sites differ. `build.sh` applies the first of `PATCHES` that fits the commit (newest first) and fails if none does; the image label `dit.patch` names it.

| patch | applies to | reads it patches |
|---|---|---|
| `temp_dataset.patch` | v5.0.1 (767770f) to v5.1.1 (a9a9d4c, pipe-anchorages `main` on 2026-12-02); written against main at b36aed6 | 3: `ReadMessages` and `ReadNamedAnchorages` in `pipelines/port_state_transitions/main.py`, `ReadPortStateTransitions` in `pipelines/port_visits/main.py` |
| `temp_dataset_incremental.patch` | pipe-anchorages PR #184 (incremental port visits), heads 2bc6bde (written against) and cd3f9b0 (current, 2026-12-03) | 4: the three above, plus the one read call site of `pipelines/port_visits/dag.py` (`ResumablePortVisitsDag.read`), which serves `ReadPortStateTransitions` and `ReadState` (the state of the day before) |

Both:

- add `src/pipe_anchorages/_dit_overlay.py` (identical in both): `temp_dataset_kwargs()` returns `{"temp_dataset": DatasetReference(...)}` when `DIT_BQ_TEMP_DATASET=<project>.<dataset>` is set, `{}` otherwise;
- add `**temp_dataset_kwargs()` to `read_from_bigquery_kwargs` of every Beam BigQuery read of the pipelines DIT runs.

`temp_dataset.patch` is frozen: the default image's tag holds its hash (`905dc761`). A new read site gets a new patch.

At PR #184's head, `pipelines/port_visits/main.py` keeps one read, in the DAG that runs without a state table (`_linear_dag`); with a state table the run goes through `dag.py`. The two pre-hooks (`verify_prior_state_hook`, `delete_port_visits_hook`) and the table hooks query BigQuery through a client, not Beam, and stage nothing.

Two pipelines of the package are left unpatched on purpose, because DIT does not run them: `anchorage-locations` and `named-anchorages` (one read each). `verify_overlay.py` counts them all the same.

Checked on 2026-12-02 with `git apply --check` on `git archive` exports (no image built): `temp_dataset.patch` applies to v5.0.1 and to a9a9d4c and not to 2bc6bde; `temp_dataset_incremental.patch` applies to 2bc6bde and not to a9a9d4c; each patched tree passes `verify_overlay.py --static-only` with its patch. `tests/test_port_visits_overlay.py` repeats this when a checkout holding the three commits is found. Re-checked on 2026-12-03 for the head cd3f9b0, by the same test: `temp_dataset_incremental.patch` applies, `temp_dataset.patch` does not, and the patched tree passes the static check.

The first version of the patch (`21aed7a5`) missed `ReadNamedAnchorages`, a side input. The first v5 staging smoke (2026-10-22, run `89744c79850f`) failed on it in every mode: Beam tried to create `beam_temp_dataset_<hex>` and got `bigquery.datasets.create` denied. Images tagged `-temp-dataset-21aed7a5` are broken for Dataflow; do not use them.

Unset, the image behaves exactly like the commit it was built from. The argument is set at pipeline construction and pickled into the source, which the workers split, so the overlay image must be **both** the submitter (`--image-tag`) and the worker (`--worker-image`). `workflows/port_visits/ais.py` sets the variable on every run, through the docker runner's `container_env`, from `--bq-temp-dataset`.

## How it differs from the encounters overlay

The encounters overlay (`dit/encounters:v4.4.0-temp-dataset-d2536aaf`) copies patched files over a published image (`docs/conventions.md`, overlay images). Its build files and patch are not in this repository, so it cannot be rebuilt from here; see [`workflows/encounters/README.md`](../../../workflows/encounters/README.md). Here the commit under test is usually a PR branch with no published image, so `build.sh` builds from the commit's own source instead: `git archive <commit>`, `git apply` the patch, `docker build --target prod`. Baseline and candidate are built the same way, so the only difference between them is the change under test.

## Build

```bash
./build.sh <pipe-anchorages repo dir> <commit-ish> <label> [--push]
# e.g.
./build.sh "$PROJECTS/anchorages_pipeline" v5.0.1 v5.0.1 --push          # the default image
./build.sh "$PROJECTS/anchorages_pipeline" PIPELINE-4690-one-record-per-vessel-instant pipeline-4690 --push
```

Image: `gcr.io/world-fishing-827/dit/pipe-anchorages:<label>-<commit7>-temp-dataset-<patch8>`, where `<patch8>` is the first 8 hex characters of the patch's sha256.

`--push` uses docker's gcloud credential helper. If gcloud is set to impersonate a service account without upload rights (e.g. `dq-monitoring@`), the push fails with `uploadArtifacts` denied. Run it as your own account instead: `CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= ./build.sh ... --push`.

Built so far:

| side | commit | image | digest | built |
|---|---|---|---|---|
| **default** (production's version) | pipe-anchorages v5.0.1, 767770f | `dit/pipe-anchorages:v5.0.1-767770f-temp-dataset-905dc761` | `sha256:a21755a13377e86359677da826c0647a7569ebd5eb75ee468dbc280d8793b106` | 2026-11-19 |
| baseline | pipe-anchorages main b36aed6 | `dit/pipe-anchorages:main-b36aed6-temp-dataset-905dc761` | `sha256:31e39bead44142e683f8cf9d54f5a06d8e288ee2ce87e96e1cde3253de2185c8` | 2026-10-22, PIPELINE-4690 |
| candidate | PR #176 head 14b4be8 | `dit/pipe-anchorages:pipeline-4690-14b4be8-temp-dataset-905dc761` | `sha256:9dd605712c24bbdcb720493dc426c0ac6888929beba0ffc501feb96f3db4c9cb` | 2026-10-22, PIPELINE-4690 |

The v5.0.1 image was checked inside the image when it was built: apache-beam 2.76.0, pipe-anchorages 5.0.1, `verify_overlay.py` passes with the read counts 2 and 1, and `pipe-anchorages port-visits --help` runs. No Dataflow job has run on it yet.

The two October images predate v5.0.1. They lack its later changes, among them the partition filter the port-visits table now requires. Use them only to reproduce the PIPELINE-4690 runs.

Superseded, broken for Dataflow (patch `21aed7a5` missed `ReadNamedAnchorages`): `main-b36aed6-temp-dataset-21aed7a5` (`sha256:ebdd9fd4…a28c07`) and `pipeline-4690-14b4be8-temp-dataset-21aed7a5` (`sha256:e06d29ee…b76ff9`).

The build fails if no patch applies (`git apply --check`), and after building runs `verify_overlay.py --patch <patch>` inside the image. That self-check asserts the variable is honoured, Beam forwards `temp_dataset` to the export source, the source then skips dataset creation, and every patched module imports the helper. Its static half, which needs neither pipe-anchorages nor Beam and also runs in DIT's tests, counts the BigQuery reads of the **whole package** (since 2026-12-02; before, only the two pipelines DIT runs): every `ReadFromBigQuery.from_query` call, per module, must be exactly what the patch covers plus the two reads left alone on purpose, and every covered read must unpack `temp_dataset_kwargs()` in its `read_from_bigquery_kwargs`. A direct call to Beam's `ReadFromBigQuery` or `ReadAllFromBigQuery` fails it too. So a read added upstream, anywhere in the package, fails the build instead of the Dataflow job. It also checks the `pipe-anchorages` console script.

### The images of the pipe-anchorages PR #184 test (pushed 2026-12-03)

The incremental port-visits test (`workflows/port_visits/README.md` § "Incremental port visits") needs two images. Both are in the registry since 2026-12-03 (digests below, read with `gcloud container images describe`); no Dataflow job has run on them yet. They were built with these commands, from a pipe-anchorages checkout that holds both commits (the PR head after `git fetch origin pull/184/head:refs/remotes/origin/pr-184`):

```bash
cd docker/overlays/pipe-anchorages-temp-dataset
# base: the PR's base, pipe-anchorages main a9a9d4c (tag v5.1.1); temp_dataset.patch
CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= ./build.sh "$PROJECTS/anchorages_pipeline" a9a9d4c v5.1.1 --push
# head: PR #184 at cd3f9b0; temp_dataset_incremental.patch
CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT= ./build.sh "$PROJECTS/anchorages_pipeline" cd3f9b0 pr184 --push
```

The images (the tag is `<label>-<commit7>-temp-dataset-<patch8>`, so it was known before the build):

| side | commit | patch | image | digest |
|---|---|---|---|---|
| base | main a9a9d4c (v5.1.1) | `temp_dataset.patch` | `gcr.io/world-fishing-827/dit/pipe-anchorages:v5.1.1-a9a9d4c-temp-dataset-905dc761` | `sha256:8b4f231d4c0452b309122a8050e2d30d0c191933c73aa80c13eba6d0ac5d2b06` |
| head | PR #184 cd3f9b0 | `temp_dataset_incremental.patch` | `gcr.io/world-fishing-827/dit/pipe-anchorages:pr184-cd3f9b0-temp-dataset-0ba56e19` | `sha256:83fbff28b6d146290aec20f7da38b91903185c3bce6c847d804f7e01d98d4985` |

The head's tag names its commit, which is how `workflows/port_visits/ais.py` knows the image holds `--incremental` (`INCREMENTAL_COMMITS`). Both build with their own Dockerfile (Beam 2.78, Python 3.13 since pipe-anchorages v5.1.0). A later head of the PR needs a new image, its commit added to `INCREMENTAL_COMMITS` (or `--assume-incremental-support`), and possibly a new patch generation if its read sites move.

## Default image

`workflows/port_visits/ais.py` defaults `--image-tag` and `--worker-image` to the row marked **default** above (`DEFAULT_OVERLAY_IMAGE`). Production's own image cannot be the default, because it has no staging-dataset option.

What follows from that:

- **A reviewed checkout runs v5.0.1.** With a clean checkout of a commit merged into pipe-anchorages `origin/main` and no image flags, the run executes the default image, whatever that commit is.
- **Unreviewed code needs its own overlay image.** For a dirty tree, a DIT snapshot or a commit not merged into `origin/main`, a run that would execute the default image refuses to start, before any cloud call. Build an overlay image of the commit with `build.sh` and pass it as both `--image-tag` and `--worker-image` (in a cross-version run: `--binding-image-tag` and `--binding-worker-image`).
- **DIT never auto-builds an image for port visits.** The shared auto-build (`dit.worker_image`) builds plain source. Such an image has no overlay, so its Dataflow job would fail when Beam tries to create a staging dataset.
- **`--build-from-source` has no overlay either.** It runs `docker compose` on the working tree. That is fine for a local `--runner docker` check. On Dataflow the workflow logs a warning.

When production bumps pipe-anchorages:

1. Build and push the overlay image of the new tag: `./build.sh <repo> <tag> <tag> --push`. The build fails if the patch no longer applies or a BigQuery read was added.
2. Add its row to the table above, with the digest.
3. Bump `DEFAULT_PIPELINE_VERSION` and `DEFAULT_OVERLAY_IMAGE` in `workflows/port_visits/ais.py`, and `ProductionTarget.deployed_version` in `cross_version_ais.py`.
4. If the Beam pin moved, bump `ANCHORAGES_PIPELINE_BEAM_VERSION` in the `Makefile` in the same commit.

`workflows/port_visits/composer_drift.py` reports the bump: it compares `DEFAULT_PIPELINE_VERSION` with the image tag of production's port-visits tasks.

## Retire it

Delete this directory if pipe-anchorages ever gains a native staging-dataset option. Then `ais.py` passes that option instead of the container variable, and its default image can be production's own.
