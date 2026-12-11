"""Orchestration declarations of the segment group's steps (pipe-segment).

See ``dit.orchestration`` for the fields and ``docs/plan.md`` § "Orchestration
capabilities" for how they map to Airflow. Nothing here is set by a run.
Neither segmenter workflow has a parallel-slices mode (``ais.py``'s
``4_daily`` runs its daily jobs one after the other, through ``dit.slices``).
``segment_vessel_daily.py``'s ``6_parallel`` (2026-12-10) tests the
``segment_vessel_daily`` step and is judged against its entry below. That
entry is ``verified``: the owner recorded the run of Cloud Build 4aed1654 by
hand on 2026-12-11.
"""
from __future__ import annotations

from dit.orchestration import (
    OWNER_CLAIM_2026_11_24,
    PARALLEL_ALLOWED,
    PARALLEL_FORBIDDEN,
    PARALLEL_UNKNOWN,
    STATUS_CLAIMED,
    STATUS_UNTESTED,
    STATUS_VERIFIED,
    PipelineOrchestration,
    StepOrchestration,
)

#: The run that showed parallel slices of segment_vessel_daily give the same
#: output as one call (recorded by the owner, 2026-12-11).
SEGMENT_VESSEL_DAILY_RUN = "Cloud Build 4aed1654"


def _unknown(step: str) -> StepOrchestration:
    return StepOrchestration(
        step=step,
        command=step,
        parallel_slices=PARALLEL_UNKNOWN,
        depends_on_previous_run=None,
        status=STATUS_UNTESTED,
        source="",
        reason="No statement by the owner; not checked.",
    )


ORCHESTRATION = PipelineOrchestration(
    pipeline="pipe-segment",
    steps=(
        StepOrchestration(
            step="segment",
            command="segment",
            parallel_slices=PARALLEL_FORBIDDEN,
            depends_on_previous_run=True,
            status=STATUS_CLAIMED,
            source=OWNER_CLAIM_2026_11_24,
            reason=(
                "Owner: the segmenter must run sequentially; no parallel yearly batches. "
                "A job continues the segments of the day before its range: the full-history "
                "segmenter reads the stored fragments, the incremental one the stored "
                "segments (workflows/pipe_segment/ais.py, check_chain)."
            ),
        ),
        _unknown("segment_identity"),
        StepOrchestration(
            step="segment_vessel_daily",
            command="segment_vessel_daily",
            parallel_slices=PARALLEL_ALLOWED,
            depends_on_previous_run=False,
            status=STATUS_VERIFIED,
            source=SEGMENT_VESSEL_DAILY_RUN,
            reason=(
                "Each day reads only segment_identity_daily over its 30-day window, never "
                "the step's own output (pipe-segment v6.1.1 and PR #257 head 9a1ca86, "
                "segment_vessel_daily.sql.j2). Cloud Build 4aed1654 (2026-12-10, staging "
                "datalake, 2025-05-01 to 2026-07-31): 15 calendar-month slices loaded at "
                "once gave the same table as one call, for v6.1.1 and the PR head. Shown "
                "for month slices only: the output table is partitioned by month and each "
                "call deletes its days first, so slices within one month may conflict in "
                "BigQuery (workflows/pipe_segment/README.md, 6_parallel)."
            ),
        ),
        _unknown("segment_info"),
        _unknown("vessel_info"),
        _unknown("segment_vessel"),
    ),
)
