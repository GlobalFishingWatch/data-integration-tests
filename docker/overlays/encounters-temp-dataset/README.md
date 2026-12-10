# encounters temp-dataset overlay

Test-only patch that lets DIT run pipe-encounters v4.4.0 on Dataflow as `automated-testing@`. It is not proposed upstream. Production's v5 DAGs run pipe-encounters v5, which has no staging-dataset option either (see [`workflows/encounters/README.md`](../../../workflows/encounters/README.md) § Behind production).

Since 2026-12-10 the overlay is the **default image** of both encounters workflows (`workflows/encounters/ais.py`, `vms.py`), as submitter and as worker, named by its digest (`DEFAULT_OVERLAY_IMAGE`), so a moved tag cannot change what runs.

## Why it exists

Both v4.4.0 steps read BigQuery with queries. Beam's `ReadFromBigQuery` stages every query result in a table inside a temporary dataset. Unless the transform is given an existing dataset (`temp_dataset=`), Beam creates `beam_temp_dataset_<hex>`, and DIT's service account may not create datasets. The published image has no option for it. It does not reject `--temp_dataset` either: v4.4.0 parses with `parse_known_args`, and Beam drops the unknown flag with a warning (checked offline in the published image, 2026-12-10). A job on the published image fails later, at its first read.

## What the patch does

`temp_dataset.patch`, paths relative to the package root (`src/pipe_encounters` in the repository, `site-packages/pipe_encounters` in the image). Five files:

| file | change |
|---|---|
| `transforms/readers.py` | `parse_temp_dataset()` turns `project.dataset` or `dataset` into a `DatasetReference`; `ReadSources` takes `temp_dataset=` and passes it to `ReadFromBigQuery` only when set |
| `options/create_options.py`, `options/merge_options.py` | an optional `--temp_dataset` |
| `create_raw_pipeline.py`, `merge_pipeline.py` | the one `ReadSources(...)` call of each passes `temp_dataset=` |

Unset, the image behaves like the published one. The argument is set at pipeline construction, so the overlay must be both submitter (`--image-tag`) and worker (`--worker-image`).

## Images

| tag | built | digest | state |
|---|---|---|---|
| `gcr.io/world-fishing-827/dit/encounters:v4.4.0-temp-dataset-d2536aaf` | 2026-07-30, from a scratch directory | `sha256:5edc1f29b0197cacfd71eeb9ef87bf39a70d3b38b64f4ced4796be4c919ce964` | the default; ran on Dataflow on 2026-07-30 (`workflows/encounters/README.md` § Run history) |

`d2536aaf` is the hash of a patch file that was never committed and is lost. `build.sh` builds the same content under the hash of `temp_dataset.patch` (`5ba3167f`), a new tag. It has not been run.

## Reconstruction, and how it was checked

The recipe was read back from the image on 2026-12-10, offline:

- `docker history` of the image: `ARG PKG=...site-packages/pipe_encounters`, five `COPY` lines (the files above, in the `Dockerfile`'s order) and one `RUN python -c ...` self-check, which the `Dockerfile` repeats word for word.
- Its first 11 layers are the published `pipe-encounters:v4.4.0` image's (`sha256:742e7fc6...`, the base `build.sh` pins), then the 6 overlay layers.
- The five files in the published image equal v4.4.0's source (`git show v4.4.0:src/pipe_encounters/...`).
- `temp_dataset.patch` applied to them gives the five files in the overlay image, byte for byte.
- In the overlay image, `create_raw_encounters --help` lists `--temp_dataset` and Beam is 2.71.0; in the published image the flag is missing. These are the checks `build.sh` runs after building.

Not checked: a build with `build.sh` (no image was built), and its push.

`tests/test_encounters_overlay.py` checks the patch's shape, and, when an `encounters_pipeline` checkout with the tag v4.4.0 is found, that it applies to v4.4.0 and patches every `ReadSources` call of the package.

## Build

```bash
./build.sh            # build and check, do not push
./build.sh --push     # and push to gcr.io/world-fishing-827/dit/encounters
```

Pushing needs `uploadArtifacts` on `world-fishing-827`. With gcloud impersonating a service account by default, run it with `CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT=`. A new image becomes the default only by changing `DEFAULT_OVERLAY_TAG` and `DEFAULT_OVERLAY_DIGEST` in `workflows/encounters/ais.py` (the default reference is built from both).

v4.4.0 only. For other encounters code, apply the patch to its `src/pipe_encounters` and build its own Dockerfile, then pass the image as both `--image-tag` and `--worker-image`. A port to v5 needs its own patch: v5 reads BigQuery through gfw-common.
