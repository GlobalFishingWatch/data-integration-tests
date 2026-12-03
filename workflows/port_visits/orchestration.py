"""Orchestration declarations of the port-visits steps (pipe-anchorages).

See ``dit.orchestration`` for the fields and ``docs/plan.md`` § "Orchestration
capabilities" for how they map to Airflow. Nothing here is set by a run: a
result reaches this file only by a human edit.

The test of step 1 is ``ais.py``'s ``6_parallel`` mode (``--steps
thin_port_messages --modes 1_bf,6_parallel --slices month``).

``port_visits[incremental]`` is step 2 run with pipe-anchorages PR #184's
``--incremental`` (``ais.py``'s ``incremental`` visits value). It is declared
apart from ``port_visits``, because the two run differently: the full rebuild
replaces its whole table, an incremental run continues the state of the day
before. Its claim is the PR's, not the owner's. ``ais.py``'s incremental chains
(``2_bfd:incremental``, ``7_bfdrerun:incremental``) run its jobs in date order,
as declared; no mode loads its slices in parallel.
"""
from __future__ import annotations

from dit.orchestration import (
    OWNER_CLAIM_2026_11_24,
    PARALLEL_ALLOWED,
    PARALLEL_FORBIDDEN,
    PARALLEL_UNKNOWN,
    STATUS_CLAIMED,
    STATUS_UNTESTED,
    PipelineOrchestration,
    StepOrchestration,
)

#: The declaration name of step 2 run incrementally (ais.py's ``incremental``
#: visits value). Not a ``--steps`` value: the step is ``port_visits`` either way.
INCREMENTAL_STEP = "port_visits[incremental]"

#: The source of the incremental step's claim.
PR_184_CLAIM = (
    "pipe-anchorages PR #184 (PIPELINE-4845), head 2bc6bde read 2026-12-02, cd3f9b0 "
    "read 2026-12-03; not verified"
)

ORCHESTRATION = PipelineOrchestration(
    pipeline="anchorages_pipeline",
    steps=(
        StepOrchestration(
            step="thin_port_messages",
            command="port-state-transitions",
            parallel_slices=PARALLEL_ALLOWED,
            depends_on_previous_run=False,
            status=STATUS_CLAIMED,
            source=OWNER_CLAIM_2026_11_24,
            reason=(
                "Owner: raw_port_events can load slices in parallel. Read, not run, at "
                "pipe-anchorages v5.0.1: the step reads messages over exactly [start, end) "
                "(assets/queries/messages.sql.j2), processes each segment-day on its own "
                "(port_state_transitions/transforms/smart_thin_records.py), deletes its own "
                "range before writing (table_config.py delete_query) and appends "
                "(port_state_transitions/main.py, WRITE_APPEND). Concurrent slices therefore "
                "write disjoint rows. What a parallel run may still show: concurrent DML on "
                "one monthly partition, or the create-table pre-hook racing."
            ),
        ),
        StepOrchestration(
            step="port_visits",
            command="port-visits",
            parallel_slices=PARALLEL_UNKNOWN,
            depends_on_previous_run=None,
            status=STATUS_UNTESTED,
            source="",
            reason=(
                "No statement by the owner. Read, not run, at pipe-anchorages v5.0.1: the "
                "step reads the thinned messages from the start date on and writes its "
                "whole output table with WRITE_TRUNCATE (port_visits/main.py), so slices "
                "would each replace the table. DIT does not run it in slices "
                "(ais.py refuses 6_parallel with this step)."
            ),
        ),
        StepOrchestration(
            step=INCREMENTAL_STEP,
            command="port-visits --incremental",
            parallel_slices=PARALLEL_FORBIDDEN,
            depends_on_previous_run=True,
            status=STATUS_CLAIMED,
            source=PR_184_CLAIM,
            reason=(
                "PR #184's own contract, read and not run at its head: an incremental run "
                "starts from the state of the day before its range (dag.py, read_state), "
                "verify_prior_state_hook refuses it when that state is missing but earlier "
                "visits exist, and a run writes the state of its last day only (main.py). "
                "So runs go in date order, one at a time. The PR: rerunning the past means "
                "rerunning up to the present (ais.py's check_chain and check_state_chain "
                "enforce this before a run)."
            ),
        ),
    ),
)
