# DIT's overlay of pipe-encounters v4.4.0: the published release image with five
# patched files copied over its installed package, so both steps pass
# --temp_dataset to Beam. Built by build.sh, which extracts the five files from
# BASE, applies temp_dataset.patch and passes them in as src/.
#
# Same layers, in the same order, as the image built on 2026-07-30
# (dit/encounters:v4.4.0-temp-dataset-d2536aaf, read from its `docker history`).
# Base image, Beam, Python and ENTRYPOINT are inherited unchanged, so the result
# serves as submitter and as Dataflow worker.
ARG BASE
FROM ${BASE}
ARG PKG=/usr/local/lib/python3.12/site-packages/pipe_encounters
COPY src/transforms/readers.py ${PKG}/transforms/readers.py
COPY src/options/create_options.py ${PKG}/options/create_options.py
COPY src/options/merge_options.py ${PKG}/options/merge_options.py
COPY src/create_raw_pipeline.py ${PKG}/create_raw_pipeline.py
COPY src/merge_pipeline.py ${PKG}/merge_pipeline.py
RUN python -c "from pipe_encounters.transforms.readers import parse_temp_dataset; from pipe_encounters.options.create_options import CreateOptions; from pipe_encounters.options.merge_options import MergeOptions; import pipe_encounters.create_raw_pipeline, pipe_encounters.merge_pipeline; r = parse_temp_dataset('p.d', 'fallback'); assert (r.projectId, r.datasetId) == ('p', 'd'), r; assert parse_temp_dataset(None, 'fallback') is None; print('overlay OK')"
